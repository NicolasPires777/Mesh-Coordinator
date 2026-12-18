package main

import (
	"crypto/subtle"
	"encoding/json"
	"io"
	"log"
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

type Content struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	Size      int64     `json:"size"`
	URL       string    `json:"url"`
	CreatedAt time.Time `json:"createdAt"`
}

// wsConn serializa escritas: o gorilla/websocket não aceita escritas concorrentes
// na mesma conexão (panic "concurrent write to websocket connection").
type wsConn struct {
	*websocket.Conn
	wmu sync.Mutex
}

func (c *wsConn) send(v any) error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	_ = c.SetWriteDeadline(time.Now().Add(10 * time.Second))
	return c.WriteJSON(v)
}

func (c *wsConn) ping() error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	return c.WriteControl(websocket.PingMessage, nil, time.Now().Add(5*time.Second))
}

type Peer struct {
	ID       string
	Conn     *wsConn
	Contents map[string]bool
	Status   map[string]any // último status enviado pelo client (o que assiste, buffer, peers abertos...)
	Since    time.Time
	Addr     string
	Caps     any   // relatório de capacidades da TV
	Logs     []any // últimas linhas de log da TV
	mu       sync.Mutex
}

const maxPeerLogs = 300

// gonePeer: aparelho que desconectou, guardado por 30 min para ver o log (ex.: o app travou na TV).
type gonePeer struct {
	ID     string         `json:"id"`
	Addr   string         `json:"addr"`
	Since  time.Time      `json:"since"`
	Left   time.Time      `json:"left"`
	Status map[string]any `json:"status"`
	Caps   any            `json:"caps"`
	Logs   []any          `json:"logs"`
}

var (
	goneMu sync.Mutex
	gone   = map[string]*gonePeer{}
)

func rememberGone(p *Peer) {
	p.mu.Lock()
	g := &gonePeer{ID: p.ID, Addr: p.Addr, Since: p.Since, Left: time.Now(), Status: p.Status, Caps: p.Caps, Logs: append([]any(nil), p.Logs...)}
	p.mu.Unlock()
	goneMu.Lock()
	defer goneMu.Unlock()
	gone[p.ID] = g
	for id, x := range gone { // limpa os antigos e limita a 50
		if time.Since(x.Left) > 30*time.Minute {
			delete(gone, id)
		}
	}
	for len(gone) > 50 {
		var oldest *gonePeer
		for _, x := range gone {
			if oldest == nil || x.Left.Before(oldest.Left) {
				oldest = x
			}
		}
		delete(gone, oldest.ID)
	}
}

func goneList() []map[string]any {
	goneMu.Lock()
	defer goneMu.Unlock()
	out := make([]map[string]any, 0, len(gone))
	for _, g := range gone {
		if time.Since(g.Left) > 30*time.Minute {
			continue
		}
		out = append(out, map[string]any{"id": g.ID, "addr": g.Addr, "left": g.Left, "logs": len(g.Logs)})
	}
	return out
}

type Hub struct {
	mu          sync.RWMutex
	peers       map[string]*Peer
	admins      map[*wsConn]bool
	contents    map[string]Content
	events      []map[string]any
	originBytes int64
	p2pBytes    int64

	// bytes pendentes de virar evento (agregados a cada 2s para não inundar o dashboard
	// agora que o client baixa em peças via Range)
	pmu     sync.Mutex
	pending map[string]*pendingTransfer
	// fluxos do último segundo (origem→peer e peer→peer), enviados ao painel a cada tick
	flows map[string]*flow
}

type pendingTransfer struct {
	Transport, Direction, PeerID, To, ContentID string
	Bytes                                       int64
}

// flow: bytes de From para To no último segundo. From = "origin" para HTTP.
type flow struct {
	From      string `json:"from"`
	To        string `json:"to"`
	ContentID string `json:"contentId"`
	Transport string `json:"transport"`
	Bytes     int64  `json:"bytes"`
}

var hub = &Hub{peers: map[string]*Peer{}, admins: map[*wsConn]bool{}, contents: map[string]Content{}, pending: map[string]*pendingTransfer{}, flows: map[string]*flow{}}
var upgrader = websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}

func (h *Hub) broadcast(v any) {
	h.mu.RLock()
	admins := make([]*wsConn, 0, len(h.admins))
	for c := range h.admins {
		admins = append(admins, c)
	}
	h.mu.RUnlock()
	for _, c := range admins {
		_ = c.send(v)
	}
}

func (h *Hub) snapshot() map[string]any {
	h.mu.RLock()
	defer h.mu.RUnlock()
	peers := make([]map[string]any, 0, len(h.peers))
	for _, p := range h.peers {
		peers = append(peers, map[string]any{"id": p.ID, "contents": p.contentList()})
	}
	cs := make([]Content, 0, len(h.contents))
	for _, c := range h.contents {
		cs = append(cs, c)
	}
	events := append([]map[string]any(nil), h.events...)
	return map[string]any{"type": "snapshot", "peers": peers, "contents": cs, "originBytes": h.originBytes, "p2pBytes": h.p2pBytes, "events": events}
}

func (p *Peer) contentList() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	ids := make([]string, 0, len(p.Contents))
	for id := range p.Contents {
		ids = append(ids, id)
	}
	return ids
}

func (h *Hub) addEvent(e map[string]any) {
	h.mu.Lock()
	h.events = append(h.events, e)
	if len(h.events) > 100 {
		h.events = h.events[len(h.events)-100:]
	}
	h.mu.Unlock()
	h.broadcast(map[string]any{"type": "event", "event": e})
}

// recordFlow registra bytes de from para to (para as linhas animadas do painel).
func (h *Hub) recordFlow(transport, from, to, contentID string, n int64) {
	if n <= 0 || to == "" {
		return
	}
	key := transport + "|" + from + "|" + to + "|" + contentID
	h.pmu.Lock()
	f := h.flows[key]
	if f == nil {
		f = &flow{From: from, To: to, ContentID: contentID, Transport: transport}
		h.flows[key] = f
	}
	f.Bytes += n
	h.pmu.Unlock()
}

// tick: a cada segundo manda ao painel os fluxos do último segundo e o estado de cada peer.
func (h *Hub) tick() {
	h.pmu.Lock()
	flows := make([]*flow, 0, len(h.flows))
	for _, f := range h.flows {
		flows = append(flows, f)
	}
	h.flows = map[string]*flow{}
	h.pmu.Unlock()

	h.mu.RLock()
	if len(h.admins) == 0 {
		h.mu.RUnlock()
		return
	}
	peers := make([]map[string]any, 0, len(h.peers))
	for _, p := range h.peers {
		p.mu.Lock()
		ids := make([]string, 0, len(p.Contents))
		for cid := range p.Contents {
			ids = append(ids, cid)
		}
		peers = append(peers, map[string]any{"id": p.ID, "contents": ids, "status": p.Status, "since": p.Since, "addr": p.Addr})
		p.mu.Unlock()
	}
	origin, p2p := h.originBytes, h.p2pBytes
	h.mu.RUnlock()
	h.broadcast(map[string]any{"type": "tick", "at": time.Now(), "flows": flows, "peers": peers, "gone": goneList(), "originBytes": origin, "p2pBytes": p2p})
}

// recordBytes soma no total na hora e agenda o evento agregado.
func (h *Hub) recordBytes(transport, direction, peerID, to, contentID string, n int64) {
	if n <= 0 {
		return
	}
	h.mu.Lock()
	if transport == "HTTP" {
		h.originBytes += n
	} else {
		h.p2pBytes += n
	}
	h.mu.Unlock()
	key := transport + "|" + direction + "|" + peerID + "|" + to + "|" + contentID
	h.pmu.Lock()
	pt := h.pending[key]
	if pt == nil {
		pt = &pendingTransfer{Transport: transport, Direction: direction, PeerID: peerID, To: to, ContentID: contentID}
		h.pending[key] = pt
	}
	pt.Bytes += n
	h.pmu.Unlock()
}

func (h *Hub) flushPending() {
	h.pmu.Lock()
	list := make([]*pendingTransfer, 0, len(h.pending))
	for _, pt := range h.pending {
		list = append(list, pt)
	}
	h.pending = map[string]*pendingTransfer{}
	h.pmu.Unlock()
	for _, pt := range list {
		h.mu.RLock()
		origin, p2p := h.originBytes, h.p2pBytes
		h.mu.RUnlock()
		e := map[string]any{"at": time.Now(), "transport": pt.Transport, "direction": pt.Direction, "contentId": pt.ContentID, "bytes": pt.Bytes}
		if pt.PeerID != "" {
			e["peerId"] = pt.PeerID
		}
		if pt.To != "" {
			e["to"] = pt.To
		}
		if pt.Transport == "HTTP" {
			e["totalOriginBytes"] = origin
		} else {
			e["totalP2PBytes"] = p2p
		}
		h.addEvent(e)
	}
}

func main() {
	_ = os.MkdirAll("data", 0755)
	loadContents()
	go func() {
		for range time.Tick(2 * time.Second) {
			hub.flushPending()
		}
	}()
	go func() {
		for range time.Tick(time.Second) {
			hub.tick()
		}
	}()
	// Redirecionamentos relativos: funcionam atrás de proxy com prefixo (ex.: /system/mesh-coord)
	http.HandleFunc("/{$}", relRedirect("admin/"))
	http.HandleFunc("/admin", relRedirect("admin/"))
	// Área administrativa (painel, WebSocket do painel e upload): protegida por ADMIN_USER/ADMIN_PASSWORD
	http.Handle("/admin/", adminAuth(http.StripPrefix("/admin/", http.FileServer(http.Dir("web")))))
	http.Handle("/admin/ws", adminAuth(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { wsHandler(w, r, "admin") })))
	http.Handle("/admin/upload", adminAuth(http.HandlerFunc(uploadHandler)))
	http.Handle("/admin/api/peer", adminAuth(http.HandlerFunc(peerInfoHandler)))
	http.Handle("/admin/api/cmd", adminAuth(http.HandlerFunc(peerCmdHandler)))
	// Usado pelas TVs: público
	http.Handle("/api/contents", cors(http.HandlerFunc(contentsHandler)))
	http.Handle("/api/download/", cors(http.HandlerFunc(downloadHandler)))
	http.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) { wsHandler(w, r, "client") })
	if os.Getenv("ADMIN_PASSWORD") == "" {
		log.Printf("ATENÇÃO: ADMIN_PASSWORD vazio, painel e upload sem senha (use só em desenvolvimento)")
	}
	addr := ":8080"
	if v := os.Getenv("ADDR"); v != "" {
		addr = v
	}
	log.Printf("Coordinator ouvindo em %s", addr)
	log.Fatal(http.ListenAndServe(addr, nil))
}

// peerInfoHandler: log e capacidades de um aparelho (conectado ou que saiu há pouco).
func peerInfoHandler(w http.ResponseWriter, r *http.Request) {
	id := r.URL.Query().Get("id")
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	hub.mu.RLock()
	p := hub.peers[id]
	hub.mu.RUnlock()
	if p != nil {
		p.mu.Lock()
		out := map[string]any{"id": p.ID, "online": true, "addr": p.Addr, "since": p.Since, "status": p.Status, "caps": p.Caps, "logs": p.Logs}
		_ = json.NewEncoder(w).Encode(out)
		p.mu.Unlock()
		return
	}
	goneMu.Lock()
	g := gone[id]
	goneMu.Unlock()
	if g == nil {
		http.Error(w, `{"error":"aparelho não encontrado"}`, http.StatusNotFound)
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"id": g.ID, "online": false, "addr": g.Addr, "since": g.Since, "left": g.Left, "status": g.Status, "caps": g.Caps, "logs": g.Logs})
}

// peerCmdHandler: manda um comando para a TV (caps-full, caps-quick, reload).
func peerCmdHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	id, cmd := r.URL.Query().Get("id"), r.URL.Query().Get("cmd")
	if cmd != "caps-full" && cmd != "caps-quick" && cmd != "reload" {
		http.Error(w, "comando inválido", http.StatusBadRequest)
		return
	}
	hub.mu.RLock()
	p := hub.peers[id]
	hub.mu.RUnlock()
	if p == nil {
		http.Error(w, "aparelho offline", http.StatusNotFound)
		return
	}
	if err := p.Conn.send(map[string]any{"type": "cmd", "cmd": cmd}); err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// relRedirect usa Location relativo (http.Redirect transformaria em caminho absoluto e
// quebraria atrás do prefixo do proxy).
func relRedirect(to string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", to)
		w.WriteHeader(http.StatusFound)
	}
}

// adminAuth exige Basic Auth quando ADMIN_PASSWORD está definido.
func adminAuth(next http.Handler) http.Handler {
	user, pass := os.Getenv("ADMIN_USER"), os.Getenv("ADMIN_PASSWORD")
	if user == "" {
		user = "admin"
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if pass != "" {
			u, p, ok := r.BasicAuth()
			if !ok || subtle.ConstantTimeCompare([]byte(u), []byte(user)) != 1 || subtle.ConstantTimeCompare([]byte(p), []byte(pass)) != 1 {
				w.Header().Set("WWW-Authenticate", `Basic realm="Mesh Coordinator", charset="UTF-8"`)
				http.Error(w, "autenticação necessária", http.StatusUnauthorized)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

// clientIP: atrás do Caddy, o IP real vem em X-Forwarded-For.
func clientIP(r *http.Request) string {
	if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
		return strings.TrimSpace(strings.Split(xff, ",")[0])
	}
	return r.RemoteAddr
}

// loadContents recupera o catálogo a partir de data/ (arquivos "<id>_<nome>"),
// para o catálogo não sumir quando o Coordinator reinicia.
func loadContents() {
	entries, err := os.ReadDir("data")
	if err != nil {
		return
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		id, name, ok := strings.Cut(e.Name(), "_")
		if !ok || id == "" || name == "" {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue
		}
		hub.contents[id] = Content{ID: id, Name: name, Size: info.Size(), URL: "/api/download/" + id, CreatedAt: info.ModTime()}
	}
	log.Printf("%d conteúdos carregados de data/", len(hub.contents))
}

func cors(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, HEAD, POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Range")
		w.Header().Set("Access-Control-Expose-Headers", "Content-Range, Content-Length, Accept-Ranges")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func contentsHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	hub.mu.RLock()
	out := make([]Content, 0, len(hub.contents))
	for _, c := range hub.contents {
		out = append(out, c)
	}
	hub.mu.RUnlock()
	_ = json.NewEncoder(w).Encode(out)
}

func uploadHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		http.Error(w, "POST required", 405)
		return
	}
	if err := r.ParseMultipartForm(64 << 20); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	f, header, err := r.FormFile("file")
	if err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	defer f.Close()
	id := strconv.FormatInt(time.Now().UnixNano(), 36)
	name := filepath.Base(header.Filename)
	dst := filepath.Join("data", id+"_"+name)
	out, err := os.Create(dst)
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	n, err := io.Copy(out, f)
	_ = out.Close()
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	c := Content{ID: id, Name: name, Size: n, URL: "/api/download/" + id, CreatedAt: time.Now()}
	hub.mu.Lock()
	hub.contents[id] = c
	hub.mu.Unlock()
	hub.broadcast(hub.snapshot())
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(c)
}

type countingWriter struct {
	http.ResponseWriter
	n int64
}

func (c *countingWriter) Write(b []byte) (int, error) {
	n, err := c.ResponseWriter.Write(b)
	c.n += int64(n)
	return n, err
}

// downloadHandler agora aceita Range (http.ServeContent): o client TV baixa o arquivo
// em peças e mistura peças vindas da origem com peças vindas dos peers.
func downloadHandler(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/api/download/")
	hub.mu.RLock()
	c, ok := hub.contents[id]
	hub.mu.RUnlock()
	if !ok {
		http.NotFound(w, r)
		return
	}
	path := filepath.Join("data", id+"_"+filepath.Base(c.Name))
	f, err := os.Open(path)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	defer f.Close()
	ct := mime.TypeByExtension(strings.ToLower(filepath.Ext(c.Name)))
	if ct == "" {
		ct = "application/octet-stream"
	}
	w.Header().Set("Content-Type", ct)
	w.Header().Set("Cache-Control", "public, max-age=86400")
	cw := &countingWriter{ResponseWriter: w}
	http.ServeContent(cw, r, "", c.CreatedAt, f)
	peer := r.URL.Query().Get("peer") // o client TV informa quem está baixando
	hub.recordBytes("HTTP", "origin_to_client", peer, "", id, cw.n)
	if peer == "" {
		peer = "anon"
	}
	hub.recordFlow("HTTP", "origin", peer, id, cw.n)
}

func wsHandler(w http.ResponseWriter, r *http.Request, want string) {
	raw, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	conn := &wsConn{Conn: raw}
	defer conn.Close()
	conn.SetReadLimit(1 << 20)
	_ = conn.SetReadDeadline(time.Now().Add(75 * time.Second))
	conn.SetPongHandler(func(string) error { return conn.SetReadDeadline(time.Now().Add(75 * time.Second)) })
	stopPing := make(chan struct{})
	defer close(stopPing)
	go func() {
		t := time.NewTicker(25 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				if conn.ping() != nil {
					return
				}
			case <-stopPing:
				return
			}
		}
	}()

	var first map[string]any
	if err := conn.ReadJSON(&first); err != nil {
		return
	}
	role, _ := first["role"].(string)
	if role != want {
		return // painel só em /admin/ws (com senha); TVs só em /ws
	}
	if role == "admin" {
		hub.mu.Lock()
		hub.admins[conn] = true
		hub.mu.Unlock()
		_ = conn.send(hub.snapshot())
		defer func() { hub.mu.Lock(); delete(hub.admins, conn); hub.mu.Unlock() }()
		for {
			var v any
			if conn.ReadJSON(&v) != nil {
				return
			}
			_ = conn.SetReadDeadline(time.Now().Add(75 * time.Second))
		}
	}
	if role != "client" {
		return
	}
	id, _ := first["peerId"].(string)
	if id == "" || len(id) > 64 {
		return
	}
	p := &Peer{ID: id, Conn: conn, Contents: map[string]bool{}, Since: time.Now(), Addr: clientIP(r)}
	goneMu.Lock()
	if g := gone[id]; g != nil {
		p.Logs, p.Caps = g.Logs, g.Caps
		delete(gone, id)
	}
	goneMu.Unlock()
	hub.mu.Lock()
	old := hub.peers[id]
	hub.peers[id] = p
	hub.mu.Unlock()
	if old != nil {
		_ = old.Conn.Close()
	}
	defer func() {
		hub.mu.Lock()
		current := hub.peers[id] == p
		if current {
			delete(hub.peers, id)
		}
		hub.mu.Unlock()
		if current {
			rememberGone(p)
		}
		hub.addEvent(map[string]any{"at": time.Now(), "transport": "SYSTEM", "message": "peer disconnected: " + id})
		broadcastPeers()
	}()
	_ = conn.send(map[string]any{"type": "welcome", "peerId": id})
	broadcastPeers()
	for {
		var msg map[string]any
		if err := conn.ReadJSON(&msg); err != nil {
			return
		}
		_ = conn.SetReadDeadline(time.Now().Add(75 * time.Second))
		switch msg["type"] {
		case "inventory":
			raw, _ := msg["contents"].([]any)
			p.mu.Lock()
			p.Contents = map[string]bool{}
			for _, v := range raw {
				if s, ok := v.(string); ok {
					p.Contents[s] = true
				}
			}
			p.mu.Unlock()
			broadcastPeers()
		case "signal":
			to, _ := msg["to"].(string)
			msg["from"] = id // o remetente vem da conexão, não do client
			hub.mu.RLock()
			target := hub.peers[to]
			hub.mu.RUnlock()
			if target != nil {
				_ = target.Conn.send(msg)
			}
		case "transfer":
			transport, _ := msg["transport"].(string)
			dir, _ := msg["direction"].(string)
			cid, _ := msg["contentId"].(string)
			bytes := int64(0)
			if x, ok := msg["bytes"].(float64); ok {
				bytes = int64(x)
			}
			if transport == "P2P" && dir == "client_to_peer" {
				to, _ := msg["to"].(string)
				hub.recordBytes("P2P", dir, id, to, cid, bytes)
				hub.recordFlow("P2P", id, to, cid, bytes)
			}
		case "status":
			st, _ := msg["status"].(map[string]any)
			p.mu.Lock()
			p.Status = st
			p.mu.Unlock()
		case "caps":
			p.mu.Lock()
			p.Caps = msg["report"]
			p.mu.Unlock()
		case "log":
			lines, _ := msg["lines"].([]any)
			p.mu.Lock()
			p.Logs = append(p.Logs, lines...)
			if len(p.Logs) > maxPeerLogs {
				p.Logs = append([]any(nil), p.Logs[len(p.Logs)-maxPeerLogs:]...)
			}
			p.mu.Unlock()
		}
	}
}

func broadcastPeers() {
	hub.mu.RLock()
	all := make([]*Peer, 0, len(hub.peers))
	for _, p := range hub.peers {
		all = append(all, p)
	}
	hub.mu.RUnlock()
	peers := make([]map[string]any, 0, len(all))
	for _, p := range all {
		peers = append(peers, map[string]any{"id": p.ID, "contents": p.contentList()})
	}
	msg := map[string]any{"type": "peers", "peers": peers}
	for _, p := range all {
		_ = p.Conn.send(msg)
	}
}
