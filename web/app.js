/* Painel do Coordinator: mapa 2D em tempo real.
   - origem no centro, aparelhos em anel
   - linha azul origem → aparelho quando ele baixa via HTTP
   - linha verde aparelho → aparelho quando um serve o outro via P2P; as setas correm na direção de quem pediu
   - tracejado: conexões WebRTC abertas (sem tráfego) e signaling
   O Coordinator manda um "tick" por segundo pelo WebSocket com os fluxos do último segundo e o estado de cada aparelho. */
(function () {
  'use strict';
  var $ = function (id) { return document.getElementById(id); };
  var C = { http: '#4d8dff', p2p: '#2fd08f', rtc: 'rgba(47,208,143,.28)', sig: 'rgba(80,104,140,.35)', node: '#0f1828',
    idle: '#4a5a72', text: '#e6edf8', muted: '#7f90a9', mixed: '#9fd0c0' };

  var state = { contents: [], peers: {}, edges: {}, events: [], origin: 0, p2p: 0, rateO: 0, rateP: 0,
    selected: null, hover: null, connected: false, gone: [], modalId: null, modalData: null };

  /* ---------------- util ---------------- */
  function fmt(n) {
    if (!n) return '0 B';
    var u = ['B', 'KB', 'MB', 'GB', 'TB'], i = 0;
    while (n >= 1024 && i < u.length - 1) { n /= 1024; i++; }
    return n.toFixed(i ? (n < 10 ? 2 : 1) : 0) + ' ' + u[i];
  }
  function fmtRate(n) { return fmt(n) + '/s'; }
  function fmtTime(s) {
    s = Math.max(0, Math.floor(s || 0));
    var h = Math.floor(s / 3600), m = Math.floor(s % 3600 / 60), x = s % 60;
    return (h ? h + ':' + (m < 10 ? '0' : '') : '') + m + ':' + (x < 10 ? '0' : '') + x;
  }
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  function short(id) { return id === 'origin' ? 'origem' : String(id).slice(0, 6); }
  function nameOf(cid) { var c = state.contents.filter(function (x) { return x.id === cid; })[0]; return c ? c.name : cid; }
  function baseName(n) { return String(n || '').replace(/\.[^.]+$/, '').replace(/[_]+/g, ' '); }
  function trunc(s, n) { s = String(s || ''); return s.length > n ? s.slice(0, n - 1) + '…' : s; }

  /* Prefixo onde o Coordinator está publicado (ex.: /system/mesh-coord): tudo o que vem antes de /admin. */
  var BASE = location.pathname.replace(/\/admin(\/.*)?$/, '');

  /* ---------------- WebSocket ---------------- */
  function connect() {
    var ws = new WebSocket((location.protocol === 'https:' ? 'wss://' : 'ws://') + location.host + BASE + '/admin/ws');
    ws.onopen = function () { ws.send(JSON.stringify({ role: 'admin' })); state.connected = true; setStatus(); };
    ws.onclose = function () { state.connected = false; setStatus(); setTimeout(connect, 2000); };
    ws.onmessage = function (e) {
      var m = JSON.parse(e.data);
      if (m.type === 'snapshot') {
        state.contents = m.contents || [];
        state.origin = m.originBytes || 0; state.p2p = m.p2pBytes || 0;
        state.events = (m.events || []).slice(-80);
        renderContents(); renderEvents(); renderKpis();
      } else if (m.type === 'event') {
        state.events.push(m.event);
        if (state.events.length > 80) state.events.shift();
        renderEvents();
      } else if (m.type === 'tick') onTick(m);
    };
  }
  function setStatus() {
    $('status').textContent = state.connected ? 'Ao vivo' : 'Reconectando…';
    $('status').className = 'pill' + (state.connected ? ' ok' : '');
  }

  function onTick(m) {
    var now = performance.now(), seen = {};
    (m.peers || []).forEach(function (p) {
      seen[p.id] = true;
      var n = state.peers[p.id];
      if (!n) n = state.peers[p.id] = { id: p.id, x: null, y: null, alpha: 0 };
      n.status = p.status || {}; n.contents = p.contents || []; n.since = p.since; n.addr = p.addr;
    });
    Object.keys(state.peers).forEach(function (id) { if (!seen[id]) delete state.peers[id]; });

    var o = 0, pp = 0;
    Object.keys(state.edges).forEach(function (k) { state.edges[k].target = 0; });
    (m.flows || []).forEach(function (f) {
      var k = f.transport + '|' + f.from + '|' + f.to;
      var e = state.edges[k];
      if (!e) e = state.edges[k] = { transport: f.transport, from: f.from, to: f.to, rate: 0, target: 0, acc: 0, parts: [], last: 0 };
      e.target += f.bytes; e.last = now; e.cid = f.contentId;
      if (f.transport === 'HTTP') o += f.bytes; else pp += f.bytes;
    });
    state.rateO = state.rateO * 0.4 + o * 0.6;
    state.rateP = state.rateP * 0.4 + pp * 0.6;
    state.origin = m.originBytes || state.origin; state.p2p = m.p2pBytes || state.p2p;
    state.gone = (m.gone || []).sort(function (a, b) { return String(b.left).localeCompare(String(a.left)); });
    layout();
    renderKpis(); renderContents(); renderDetail(); renderGone();
  }

  function renderGone() {
    $('gone-panel').style.display = state.gone.length ? '' : 'none';
    $('gone').innerHTML = state.gone.map(function (g) {
      var mins = Math.round((Date.now() - new Date(g.left).getTime()) / 60000);
      return '<div data-id="' + esc(g.id) + '"><span>' + esc(short(g.id)) + ' · ' + esc(g.addr || '') + '</span><span>há ' + mins + ' min · ' + g.logs + ' linhas</span></div>';
    }).join('');
  }
  $('gone').addEventListener('click', function (e) {
    var el = e.target.closest('[data-id]');
    if (el) openModal(el.getAttribute('data-id'));
  });

  /* ---------------- log e capacidades de um aparelho ---------------- */
  function openModal(id) {
    state.modalId = id; state.modalData = null;
    $('modal').classList.remove('hidden');
    $('m-title').textContent = 'Aparelho ' + short(id);
    $('m-caps').innerHTML = $('m-logs').innerHTML = '<p class="muted small">Carregando…</p>';
    loadModal();
  }
  function closeModal() { state.modalId = null; $('modal').classList.add('hidden'); }
  function loadModal() {
    var id = state.modalId;
    if (!id) return;
    fetch(BASE + '/admin/api/peer?id=' + encodeURIComponent(id), { cache: 'no-store' }).then(function (r) {
      if (!r.ok) throw new Error(r.status === 404 ? 'aparelho não encontrado (saiu há mais de 30 min?)' : 'HTTP ' + r.status);
      return r.json();
    }).then(function (d) {
      if (state.modalId !== id) return;
      state.modalData = d;
      renderModal();
    }).catch(function (e) { $('m-logs').innerHTML = '<p class="muted small">' + esc(e.message) + '</p>'; });
  }
  setInterval(loadModal, 2000);

  function renderModal() {
    var d = state.modalData;
    if (!d) return;
    $('m-state').textContent = d.online ? 'online · ' + (d.addr || '') : 'saiu às ' + new Date(d.left).toLocaleTimeString('pt-BR');
    $('m-state').className = 'pill' + (d.online ? ' ok' : '');
    $('m-full').disabled = !d.online;
    var caps = d.caps;
    if (!caps || !caps.sections) $('m-caps').innerHTML = '<p class="muted small">A TV ainda não enviou o relatório (o teste rápido roda ~2s após abrir o app).</p>';
    else {
      var keep = $('m-caps').scrollTop;
      $('m-caps').innerHTML = '<p class="muted small" style="margin-bottom:8px">' + (caps.full ? 'Teste completo' : 'Teste rápido') + ' · ' + esc(new Date(caps.at).toLocaleTimeString('pt-BR')) + '</p>' +
        caps.sections.map(function (s) {
          return '<div class="csec' + (s.id === 'summary' ? ' csum' : '') + '"><h4>' + esc(s.title) + '</h4>' + (s.items || []).map(function (it) {
            var ic = it.ok === true ? '<span class="ok">✓</span>' : it.ok === false ? '<span class="no">✗</span>' : '<span class="inf">·</span>';
            return '<div class="crow">' + ic + '<span class="k">' + esc(it.k) + '</span><span class="v">' + esc(it.v) + (it.note ? '<small>' + esc(it.note) + '</small>' : '') + '</span></div>';
          }).join('') + '</div>';
        }).join('');
      $('m-caps').scrollTop = keep;
    }
    var onlyWarn = $('m-warn').checked;
    var logs = (d.logs || []).filter(function (l) { return !onlyWarn || l.level === 'warn' || l.level === 'error'; }).slice().reverse();
    $('m-logs').innerHTML = logs.length ? logs.map(function (l) {
      return '<div class="' + esc(l.level) + '">' + esc(l.t) + '  ' + esc(l.msg) + '</div>';
    }).join('') : '<p class="muted small">Sem linhas.</p>';
  }
  $('m-warn').onchange = renderModal;
  $('m-close').onclick = closeModal;
  document.addEventListener('keydown', function (e) { if (e.key === 'Escape') closeModal(); });
  $('m-full').onclick = function () {
    var id = state.modalId;
    fetch(BASE + '/admin/api/cmd?id=' + encodeURIComponent(id) + '&cmd=caps-full', { method: 'POST' }).then(function (r) {
      $('m-full').textContent = r.ok ? 'Pedido enviado: aguarde ~10s' : 'Falhou (' + r.status + ')';
      setTimeout(function () { $('m-full').textContent = 'Rodar teste completo na TV'; }, 6000);
    });
  };
  $('m-copy').onclick = function () {
    var d = state.modalData;
    if (!d) return;
    var txt = 'Aparelho ' + d.id + ' (' + (d.addr || '') + ')\n\n== Capacidades ==\n';
    ((d.caps && d.caps.sections) || []).forEach(function (s) {
      txt += '\n[' + s.title + ']\n';
      (s.items || []).forEach(function (it) { txt += (it.ok === true ? '✓ ' : it.ok === false ? '✗ ' : '· ') + it.k + ': ' + it.v + '\n'; });
    });
    txt += '\n== Log ==\n' + (d.logs || []).map(function (l) { return l.t + ' [' + l.level + '] ' + l.msg; }).join('\n');
    var done = function () { $('m-copy').textContent = 'Copiado!'; setTimeout(function () { $('m-copy').textContent = 'Copiar tudo'; }, 2000); };
    if (navigator.clipboard && window.isSecureContext) navigator.clipboard.writeText(txt).then(done);
    else { var ta = document.createElement('textarea'); ta.value = txt; document.body.appendChild(ta); ta.select(); document.execCommand('copy'); ta.remove(); done(); }
  };

  /* ---------------- painel lateral ---------------- */
  function renderKpis() {
    var ids = Object.keys(state.peers);
    $('k-peers').textContent = ids.length;
    $('k-watching').textContent = ids.filter(function (id) { return state.peers[id].status && state.peers[id].status.watching; }).length;
    $('k-orate').textContent = fmtRate(state.rateO);
    $('k-prate').textContent = fmtRate(state.rateP);
    var tot = state.origin + state.p2p;
    $('k-share').textContent = tot ? Math.round(100 * state.p2p / tot) + '% via P2P' : '—';
    $('k-sharebar').style.width = (tot ? 100 * state.p2p / tot : 0) + '%';
    $('k-totals').textContent = fmt(state.origin) + ' · ' + fmt(state.p2p);
    $('empty').style.display = ids.length ? 'none' : 'block';
  }

  function renderContents() {
    var holders = {}, watching = {};
    Object.keys(state.peers).forEach(function (id) {
      var p = state.peers[id];
      (p.contents || []).forEach(function (c) { holders[c] = (holders[c] || 0) + 1; });
      if (p.status && p.status.watching) watching[p.status.watching.id] = (watching[p.status.watching.id] || 0) + 1;
    });
    var list = state.contents.slice().sort(function (a, b) { return String(b.createdAt).localeCompare(String(a.createdAt)); });
    $('contents').innerHTML = list.map(function (c) {
      return '<div class="content"><span><b title="' + esc(c.name) + '">' + esc(baseName(c.name)) + '</b><small>' + fmt(c.size) + '</small></span>' +
        '<span class="nums">' + (watching[c.id] || 0) + ' assistindo<br>' + (holders[c.id] || 0) + ' com cache</span></div>';
    }).join('') || '<p class="muted small">Nenhum conteúdo publicado.</p>';
  }

  function renderEvents() {
    $('events').innerHTML = state.events.slice().reverse().slice(0, 60).map(function (e) {
      var t = new Date(e.at || Date.now()).toLocaleTimeString('pt-BR');
      var what = '  ' + fmt(e.bytes) + '  ' + esc(trunc(baseName(nameOf(e.contentId)), 14));
      if (e.transport === 'HTTP') return '<div class="http">' + t + ' HTTP origem → ' + esc(short(e.peerId || '?')) + what + '</div>';
      if (e.transport === 'P2P') return '<div class="p2p">' + t + ' P2P  ' + esc(short(e.peerId)) + ' → ' + esc(e.to ? short(e.to) : 'peers') + what + '</div>';
      return '<div class="sys">' + t + '  ' + esc(e.message || e.transport) + '</div>';
    }).join('');
  }

  function renderDetail() {
    var p = state.selected && state.peers[state.selected];
    if (!p) {
      state.selected = null;
      $('d-title').textContent = 'Visão geral';
      var ids = Object.keys(state.peers), rtc = 0;
      ids.forEach(function (id) { rtc += ((state.peers[id].status || {}).peers || []).length; });
      $('detail').innerHTML = '<dl>' +
        '<dt>Aparelhos online</dt><dd>' + ids.length + '</dd>' +
        '<dt>Conexões WebRTC</dt><dd>' + Math.round(rtc / 2) + '</dd>' +
        '<dt>Origem agora</dt><dd>' + fmtRate(state.rateO) + '</dd>' +
        '<dt>P2P agora</dt><dd>' + fmtRate(state.rateP) + '</dd></dl>' +
        '<p class="muted small" style="margin-top:8px">Clique em um aparelho no mapa para ver os detalhes.</p>';
      return;
    }
    var s = p.status || {}, w = s.watching;
    $('d-title').textContent = 'Aparelho ' + short(p.id);
    var since = p.since ? Math.round((Date.now() - new Date(p.since).getTime()) / 1000) : 0;
    var rows = [['ID', p.id], ['Endereço', p.addr || '—'], ['Conectado há', fmtTime(since)], ['Tela', s.screen || '—']];
    var html = '';
    if (w) {
      var tot = (w.p2p || 0) + (w.http || 0);
      rows.push(['Assistindo', baseName(w.name)], ['Posição', fmtTime(w.t) + ' / ' + fmtTime(w.dur)], ['Buffer à frente', (w.ahead || 0) + ' s'],
        ['Estado', w.state], ['Modo', w.mode], ['Recebido P2P', fmt(w.p2p)], ['Recebido HTTP', fmt(w.http)],
        ['Peças', (w.have || 0) + ' / ' + (w.n || 0)], ['Travamentos', w.stalls || 0]);
      html = '<div class="split"><i style="width:' + (tot ? 100 * w.p2p / tot : 0) + '%"></i><i style="width:' + (tot ? 100 * w.http / tot : 0) + '%"></i></div>';
    } else rows.push(['Assistindo', 'nada (servindo do cache)']);
    rows.push(['Enviou a peers', fmt(s.up)], ['Cache', fmt(s.cache)], ['WebRTC abertos', (s.peers || []).map(short).join(', ') || '—'],
      ['Falhas de conexão P2P', s.rtcFails || 0],
      ['Conteúdos em cache', (p.contents || []).length]);
    $('detail').innerHTML = html + '<dl>' + rows.map(function (r) { return '<dt>' + r[0] + '</dt><dd title="' + esc(r[1]) + '">' + esc(r[1]) + '</dd>'; }).join('') + '</dl>' +
      '<div class="btns"><button data-act="modal">Log e capacidades</button><button data-act="full">Rodar teste completo na TV</button><button data-act="reload">Recarregar app na TV</button></div>';
  }

  $('detail').addEventListener('click', function (e) {
    var b = e.target.closest('button[data-act]'), id = state.selected;
    if (!b || !id) return;
    var act = b.getAttribute('data-act');
    if (act === 'modal') return openModal(id);
    var cmd = act === 'full' ? 'caps-full' : 'reload';
    fetch(BASE + '/admin/api/cmd?id=' + encodeURIComponent(id) + '&cmd=' + cmd, { method: 'POST' }).then(function (r) {
      b.textContent = r.ok ? 'Enviado' : 'Falhou (' + r.status + ')';
    });
  });

  /* ---------------- upload ---------------- */
  $('file').onchange = function () {
    var f = this.files[0]; if (!f) return;
    var fd = new FormData(); fd.append('file', f);
    $('uploadMsg').textContent = 'Enviando ' + f.name + '…';
    var xhr = new XMLHttpRequest();
    xhr.open('POST', BASE + '/admin/upload');
    xhr.upload.onprogress = function (e) { if (e.lengthComputable) $('uploadMsg').textContent = 'Enviando ' + f.name + '… ' + Math.round(100 * e.loaded / e.total) + '%'; };
    xhr.onload = function () { $('uploadMsg').textContent = xhr.status === 200 ? 'Publicado: ' + f.name : 'Erro: ' + xhr.responseText; };
    xhr.onerror = function () { $('uploadMsg').textContent = 'Erro de rede no upload'; };
    xhr.send(fd);
    this.value = '';
  };

  /* ---------------- mapa ---------------- */
  var cv = $('net'), ctx = cv.getContext('2d'), W = 0, H = 0, DPR = 1;
  var ORIGIN = { id: 'origin', x: 0, y: 0, r: 46 };
  var NODE_R = 26;

  function resize() {
    var r = cv.getBoundingClientRect();
    DPR = window.devicePixelRatio || 1;
    W = r.width; H = r.height;
    cv.width = Math.round(W * DPR); cv.height = Math.round(H * DPR);
    ctx.setTransform(DPR, 0, 0, DPR, 0, 0);
    layout();
  }
  window.addEventListener('resize', resize);

  /* Anéis em volta da origem, ordem estável (por hora de conexão). */
  function layout() {
    ORIGIN.x = W / 2; ORIGIN.y = H / 2 - 10;
    var ids = Object.keys(state.peers).sort(function (a, b) {
      var pa = state.peers[a], pb = state.peers[b];
      return String(pa.since).localeCompare(String(pb.since)) || (a < b ? -1 : 1);
    });
    var R = Math.max(120, Math.min(W, H - 60) * 0.4);
    var rings = [], left = ids.length, k = 0;
    while (left > 0) { var cap = 12 + k * 8; rings.push(Math.min(cap, left)); left -= cap; k++; }
    var idx = 0;
    rings.forEach(function (count, ri) {
      var rad = rings.length === 1 ? R : R * (0.55 + 0.45 * ri / (rings.length - 1));
      for (var j = 0; j < count; j++) {
        var a = -Math.PI / 2 + (2 * Math.PI * j) / count + (ri % 2 ? Math.PI / count : 0);
        var n = state.peers[ids[idx++]];
        n.tx = ORIGIN.x + Math.cos(a) * rad * (W > H ? 1.25 : 1);
        n.ty = ORIGIN.y + Math.sin(a) * rad;
        if (n.x === null) { n.x = ORIGIN.x + (n.tx - ORIGIN.x) * 0.6; n.y = ORIGIN.y + (n.ty - ORIGIN.y) * 0.6; }
      }
    });
  }

  function nodeOf(id) { return id === 'origin' ? ORIGIN : state.peers[id]; }
  function radiusOf(n) { return n === ORIGIN ? ORIGIN.r : NODE_R; }

  /* Curva quadrática A→B. P2P curva para um lado (A→B e B→A não se sobrepõem) e se afasta da caixa da origem. */
  function curve(a, b, bend, avoidOrigin) {
    var mx = (a.x + b.x) / 2, my = (a.y + b.y) / 2, dx = b.x - a.x, dy = b.y - a.y, len = Math.sqrt(dx * dx + dy * dy) || 1;
    var cx = mx - dy / len * bend * len, cy = my + dx / len * bend * len;
    if (avoidOrigin) {
      var ox = mx - ORIGIN.x, oy = my - ORIGIN.y, d = Math.sqrt(ox * ox + oy * oy);
      var push = Math.max(0, 150 - d) * 2.2;
      if (push > 0) {
        if (d < 1) { ox = -dy; oy = dx; d = len; } // passa exatamente pelo centro: empurra para o lado
        cx += ox / d * push; cy += oy / d * push;
      }
    }
    return { ax: a.x, ay: a.y, bx: b.x, by: b.y, cx: cx, cy: cy, len: len };
  }
  function pt(c, t) {
    var u = 1 - t;
    return { x: u * u * c.ax + 2 * u * t * c.cx + t * t * c.bx, y: u * u * c.ay + 2 * u * t * c.cy + t * t * c.by,
      tx: 2 * u * (c.cx - c.ax) + 2 * t * (c.bx - c.cx), ty: 2 * u * (c.cy - c.ay) + 2 * t * (c.by - c.cy) };
  }
  function strokeCurve(c, t0, t1) {
    ctx.beginPath();
    var p = pt(c, t0); ctx.moveTo(p.x, p.y);
    for (var i = 1; i <= 24; i++) { p = pt(c, t0 + (t1 - t0) * i / 24); ctx.lineTo(p.x, p.y); }
    ctx.stroke();
  }

  function modeColor(w) {
    if (!w) return C.idle;
    if (w.mode === 'P2P' || w.mode === 'Cache') return C.p2p;
    if (w.mode === 'HTTP') return C.http;
    if (w.mode === 'Misto') return 'mixed';
    return C.idle;
  }

  var last = performance.now();
  function frame(now) {
    var dt = Math.min(0.05, (now - last) / 1000); last = now;
    ctx.clearRect(0, 0, W, H);
    drawGrid();

    var ids = Object.keys(state.peers);
    ids.forEach(function (id) {
      var n = state.peers[id];
      n.x += (n.tx - n.x) * Math.min(1, dt * 4); n.y += (n.ty - n.y) * Math.min(1, dt * 4);
      n.alpha = Math.min(1, n.alpha + dt * 2);
    });
    var focus = state.hover || state.selected;

    // signaling (tracejado fraco)
    ctx.setLineDash([2, 5]); ctx.lineWidth = 1;
    ids.forEach(function (id) {
      var n = state.peers[id];
      ctx.strokeStyle = focus && focus !== id ? 'rgba(80,104,140,.15)' : C.sig;
      var c = curve(ORIGIN, n, 0), t0 = ORIGIN.r / c.len, t1 = 1 - NODE_R / c.len;
      strokeCurve(c, t0, t1);
    });
    // conexões WebRTC abertas
    ctx.setLineDash([4, 4]); ctx.lineWidth = 1.2;
    var drawn = {};
    ids.forEach(function (id) {
      ((state.peers[id].status || {}).peers || []).forEach(function (o) {
        var key = id < o ? id + o : o + id;
        if (drawn[key] || !state.peers[o]) return;
        drawn[key] = true;
        ctx.strokeStyle = focus && focus !== id && focus !== o ? 'rgba(47,208,143,.1)' : C.rtc;
        var c = curve(state.peers[id], state.peers[o], 0, true);
        strokeCurve(c, NODE_R / c.len, 1 - NODE_R / c.len);
      });
    });
    ctx.setLineDash([]);

    // fluxos
    Object.keys(state.edges).forEach(function (k) {
      var e = state.edges[k], a = nodeOf(e.from), b = nodeOf(e.to);
      e.rate += (e.target - e.rate) * Math.min(1, dt * 3);
      var idle = (now - e.last) / 1000;
      var fade = idle < 1.6 ? 1 : Math.max(0, 1 - (idle - 1.6) / 2.5);
      if (!a || !b || (fade <= 0 && !e.parts.length)) { if (fade <= 0) delete state.edges[k]; return; }
      var color = e.transport === 'HTTP' ? C.http : C.p2p;
      var c = curve(a, b, e.transport === 'P2P' ? 0.12 : 0.0, e.transport === 'P2P');
      var t0 = radiusOf(a) / c.len, t1 = 1 - (radiusOf(b) + 4) / c.len;
      var dim = focus && focus !== e.from && focus !== e.to ? 0.25 : 1;
      var w = 1.5 + Math.min(7, Math.log(1 + e.rate / 65536) * 1.6);

      ctx.globalAlpha = fade * dim;
      ctx.strokeStyle = color; ctx.lineWidth = w; ctx.lineCap = 'round';
      ctx.shadowColor = color; ctx.shadowBlur = 10;
      strokeCurve(c, t0, t1);
      ctx.shadowBlur = 0;

      // setas correndo de quem envia para quem pediu
      if (fade > 0.5 && e.rate > 1024) {
        e.acc += dt * Math.min(9, 1.2 + e.rate / (96 * 1024));
        while (e.acc >= 1) { e.acc -= 1; e.parts.push(0); }
      }
      var speed = 1 / Math.max(0.6, Math.min(1.6, c.len / 260));
      for (var i = e.parts.length - 1; i >= 0; i--) {
        e.parts[i] += dt * speed;
        if (e.parts[i] >= 1) { e.parts.splice(i, 1); continue; }
        var p = pt(c, t0 + (t1 - t0) * e.parts[i]);
        drawArrow(p.x, p.y, Math.atan2(p.ty, p.tx), 4 + w * 0.6, '#ffffff', color);
      }
      // taxa no meio da linha
      if (e.rate > 2048 && fade > 0.3) {
        var m = pt(c, 0.5);
        label(m.x, m.y - 10 - w, fmtRate(e.rate), color);
      }
      ctx.globalAlpha = 1;
    });

    drawOrigin();
    ids.forEach(function (id) { drawPeer(state.peers[id], focus); });
    requestAnimationFrame(frame);
  }

  function drawGrid() {
    ctx.fillStyle = 'rgba(120,150,190,.07)';
    for (var x = 20; x < W; x += 28) for (var y = 20; y < H; y += 28) ctx.fillRect(x, y, 1.5, 1.5);
  }

  function drawArrow(x, y, ang, s, fill, glow) {
    ctx.save();
    ctx.translate(x, y); ctx.rotate(ang);
    ctx.shadowColor = glow; ctx.shadowBlur = 8;
    ctx.fillStyle = fill;
    ctx.beginPath(); ctx.moveTo(s, 0); ctx.lineTo(-s * 0.8, s * 0.75); ctx.lineTo(-s * 0.35, 0); ctx.lineTo(-s * 0.8, -s * 0.75); ctx.closePath();
    ctx.fill();
    ctx.restore();
  }

  function label(x, y, text, color) {
    ctx.font = '600 11px Inter, system-ui, sans-serif';
    var w = ctx.measureText(text).width + 12;
    ctx.fillStyle = 'rgba(7,11,20,.85)';
    roundRect(x - w / 2, y - 9, w, 18, 9); ctx.fill();
    ctx.strokeStyle = color; ctx.lineWidth = 1; ctx.stroke();
    ctx.fillStyle = '#e6edf8'; ctx.textAlign = 'center'; ctx.textBaseline = 'middle';
    ctx.fillText(text, x, y);
  }

  function roundRect(x, y, w, h, r) {
    ctx.beginPath();
    ctx.moveTo(x + r, y); ctx.arcTo(x + w, y, x + w, y + h, r); ctx.arcTo(x + w, y + h, x, y + h, r);
    ctx.arcTo(x, y + h, x, y, r); ctx.arcTo(x, y, x + w, y, r); ctx.closePath();
  }

  function drawOrigin() {
    var x = ORIGIN.x, y = ORIGIN.y, w = 128, h = 74;
    var g = ctx.createLinearGradient(x, y - h / 2, x, y + h / 2);
    g.addColorStop(0, '#16325f'); g.addColorStop(1, '#0d1c36');
    ctx.shadowColor = state.rateO > 1024 ? C.http : 'rgba(0,0,0,.5)'; ctx.shadowBlur = state.rateO > 1024 ? 24 : 12;
    ctx.fillStyle = g; roundRect(x - w / 2, y - h / 2, w, h, 14); ctx.fill();
    ctx.shadowBlur = 0;
    ctx.strokeStyle = '#3d6fd0'; ctx.lineWidth = 1.5; ctx.stroke();
    // ícone de servidor
    ctx.fillStyle = '#8db6ff';
    for (var i = 0; i < 3; i++) { roundRect(x - 50, y - 22 + i * 15, 22, 11, 3); ctx.fill(); }
    ctx.fillStyle = '#e6edf8'; ctx.textAlign = 'left'; ctx.textBaseline = 'middle';
    ctx.font = '800 14px Inter, system-ui, sans-serif'; ctx.fillText('ORIGEM', x - 20, y - 12);
    ctx.font = '600 12px Inter, system-ui, sans-serif'; ctx.fillStyle = '#8db6ff';
    ctx.fillText('↑ ' + fmtRate(state.rateO), x - 20, y + 10);
  }

  function drawPeer(n, focus) {
    var s = n.status || {}, w = s.watching, x = n.x, y = n.y, r = NODE_R;
    var dim = focus && focus !== n.id && !related(focus, n.id) ? 0.35 : 1;
    ctx.globalAlpha = n.alpha * dim;
    var col = modeColor(w);
    if (state.selected === n.id || state.hover === n.id) {
      ctx.fillStyle = 'rgba(255,255,255,.08)'; ctx.beginPath(); ctx.arc(x, y, r + 10, 0, Math.PI * 2); ctx.fill();
    }
    ctx.fillStyle = C.node; ctx.beginPath(); ctx.arc(x, y, r, 0, Math.PI * 2); ctx.fill();
    ctx.lineWidth = 3;
    if (col === 'mixed') {
      var tot = (w.p2p || 0) + (w.http || 0), share = tot ? w.p2p / tot : 0.5;
      ctx.strokeStyle = C.p2p; ctx.beginPath(); ctx.arc(x, y, r, -Math.PI / 2, -Math.PI / 2 + share * Math.PI * 2); ctx.stroke();
      ctx.strokeStyle = C.http; ctx.beginPath(); ctx.arc(x, y, r, -Math.PI / 2 + share * Math.PI * 2, Math.PI * 1.5); ctx.stroke();
    } else { ctx.strokeStyle = col; ctx.beginPath(); ctx.arc(x, y, r, 0, Math.PI * 2); ctx.stroke(); }
    // posição no vídeo
    if (w && w.dur) {
      ctx.strokeStyle = 'rgba(255,255,255,.85)'; ctx.lineWidth = 2;
      ctx.beginPath(); ctx.arc(x, y, r + 5, -Math.PI / 2, -Math.PI / 2 + Math.min(1, w.t / w.dur) * Math.PI * 2); ctx.stroke();
    }
    // ícone: TV
    ctx.strokeStyle = '#cfdaeb'; ctx.lineWidth = 1.6;
    roundRect(x - 11, y - 9, 22, 15, 3); ctx.stroke();
    ctx.beginPath(); ctx.moveTo(x - 5, y + 10); ctx.lineTo(x + 5, y + 10); ctx.stroke();
    if (w && w.state === 'playing') { ctx.fillStyle = C.p2p; ctx.beginPath(); ctx.moveTo(x - 3, y - 5); ctx.lineTo(x + 4, y - 1.5); ctx.lineTo(x - 3, y + 2); ctx.closePath(); ctx.fill(); }
    if (w && w.state === 'buffering') { ctx.fillStyle = '#f5b84a'; ctx.beginPath(); ctx.arc(x, y - 1.5, 3, 0, Math.PI * 2); ctx.fill(); }

    // rótulos do lado de fora do anel (as linhas chegam pelo lado da origem)
    var lines = [{ t: short(n.id), f: '700 12px Inter, system-ui, sans-serif', c: C.text }];
    if (w) {
      var tot2 = (w.p2p || 0) + (w.http || 0);
      lines.push({ t: trunc(baseName(w.name), 22), f: '11px Inter, system-ui, sans-serif', c: '#b8c6da' });
      lines.push({ t: (w.state === 'buffering' ? 'carregando · ' : '') + (tot2 ? Math.round(100 * w.p2p / tot2) + '% P2P · ' : '') + 'buffer ' + Math.round(w.ahead || 0) + 's',
        f: '11px Inter, system-ui, sans-serif', c: w.state === 'buffering' ? '#f5b84a' : C.muted });
    } else lines.push({ t: s.screen === 'diag' ? 'diagnóstico' : 'ocioso · ' + (n.contents || []).length + ' no cache', f: '11px Inter, system-ui, sans-serif', c: C.muted });
    var dx = x - ORIGIN.x, dy = y - ORIGIN.y, lh = 14, bh = lines.length * lh, bw = 0;
    lines.forEach(function (l) { ctx.font = l.f; bw = Math.max(bw, ctx.measureText(l.t).width); });
    var lx, ly, align;
    if (Math.abs(dy) > Math.abs(dx) * 0.5) { align = 'center'; lx = x; ly = dy < 0 ? y - r - 14 - bh : y + r + 12; }
    else { align = dx < 0 ? 'right' : 'left'; lx = dx < 0 ? x - r - 14 : x + r + 14; ly = y - bh / 2; }
    var bx = align === 'center' ? lx - bw / 2 : align === 'right' ? lx - bw : lx;
    ctx.fillStyle = 'rgba(7,11,20,.72)'; roundRect(bx - 6, ly - 3, bw + 12, bh + 6, 6); ctx.fill();
    ctx.textAlign = align; ctx.textBaseline = 'top';
    lines.forEach(function (l, k) { ctx.font = l.f; ctx.fillStyle = l.c; ctx.fillText(l.t, lx, ly + k * lh); });
    ctx.globalAlpha = 1;
  }

  function related(a, b) {
    return Object.keys(state.edges).some(function (k) {
      var e = state.edges[k];
      return (e.from === a && e.to === b) || (e.from === b && e.to === a);
    });
  }

  /* ---------------- interação ---------------- */
  function hit(mx, my) {
    var best = null, bd = Infinity;
    Object.keys(state.peers).forEach(function (id) {
      var n = state.peers[id], d = Math.hypot(n.x - mx, n.y - my);
      if (d < NODE_R + 10 && d < bd) { bd = d; best = id; }
    });
    return best;
  }
  cv.addEventListener('mousemove', function (e) {
    var r = cv.getBoundingClientRect(), mx = e.clientX - r.left, my = e.clientY - r.top, id = hit(mx, my), tip = $('tip');
    state.hover = id;
    cv.style.cursor = id ? 'pointer' : 'default';
    if (!id) { tip.style.display = 'none'; return; }
    var n = state.peers[id], w = (n.status || {}).watching;
    var lines = ['<b>' + esc(short(id)) + '</b>  <span class="muted">' + esc(n.addr || '') + '</span>'];
    if (w) lines.push(esc(baseName(w.name)), fmtTime(w.t) + ' / ' + fmtTime(w.dur) + ' · ' + esc(w.mode) + ' · buffer ' + w.ahead + 's',
      'P2P ' + fmt(w.p2p) + ' · HTTP ' + fmt(w.http));
    else lines.push('ocioso');
    Object.keys(state.edges).forEach(function (k) {
      var e = state.edges[k];
      if (e.rate < 1024) return;
      if (e.to === id) lines.push('<span style="color:' + (e.transport === 'HTTP' ? C.http : C.p2p) + '">← ' + fmtRate(e.rate) + ' de ' + esc(short(e.from)) + '</span>');
      if (e.from === id) lines.push('<span style="color:' + C.p2p + '">→ ' + fmtRate(e.rate) + ' para ' + esc(short(e.to)) + '</span>');
    });
    tip.innerHTML = lines.join('<br>');
    tip.style.display = 'block';
    tip.style.left = Math.min(mx + 18, r.width - tip.offsetWidth - 8) + 'px';
    tip.style.top = Math.min(my + 14, r.height - tip.offsetHeight - 8) + 'px';
  });
  cv.addEventListener('mouseleave', function () { state.hover = null; $('tip').style.display = 'none'; });
  cv.addEventListener('click', function (e) {
    var r = cv.getBoundingClientRect();
    state.selected = hit(e.clientX - r.left, e.clientY - r.top);
    renderDetail();
  });

  resize();
  renderKpis();
  connect();
  requestAnimationFrame(frame);
})();
