# Mesh Coordinator

Coordenador da CDN P2P do [Mesh Client](https://github.com/NicolasPires777/Mesh-Client): catálogo, origem HTTP
(com Range), signaling WebRTC e painel em tempo real.

## Rodar

```bash
go run .                       # http://localhost:8080/admin  (sem senha em dev)
# ou
docker compose up --build
```

## Variáveis

| Variável | Padrão | Para quê |
| --- | --- | --- |
| `ADDR` | `:8080` | endereço de escuta |
| `ADMIN_USER` | `admin` | login do painel |
| `ADMIN_PASSWORD` | vazio | senha do painel/upload; **vazio = sem senha (só dev)** |

Os vídeos ficam em `data/` (`/app/data` no container, use um volume).

## Rotas

| Rota | Acesso | Uso |
| --- | --- | --- |
| `GET /api/contents` | público | catálogo |
| `GET /api/download/{id}?peer={peerId}` | público | origem HTTP com Range; `peer` alimenta o painel |
| `WS /ws` | público | signaling das TVs (`inventory`, `signal`, `transfer`, `status`) |
| `/admin/` | Basic Auth | painel |
| `WS /admin/ws` | Basic Auth | tempo real do painel (`snapshot`, `event`, `tick` a cada 1s) |
| `POST /admin/upload` | Basic Auth | envio de vídeo (multipart, campo `file`) |
| `GET /admin/api/peer?id=` | Basic Auth | log (últimas 300 linhas) e capacidades de um aparelho, online ou que saiu há até 30 min |
| `POST /admin/api/cmd?id=&cmd=` | Basic Auth | comando para a TV: `caps-full`, `caps-quick`, `reload` |

Todos os caminhos e redirecionamentos são relativos: funciona atrás de proxy com prefixo
(ex.: Caddy `handle_path /system/mesh-coord/*`).

## Painel

Mapa 2D com a origem no centro e os aparelhos em volta. Linha azul = origem → aparelho (HTTP);
linha verde = aparelho → aparelho (P2P), com setas indo para quem pediu; tracejado = WebRTC aberto sem tráfego.
Passe o mouse num aparelho para ver o que ele recebe e envia; clique para os detalhes (incluindo falhas de conexão P2P).
Nos detalhes: "Log e capacidades" abre o log da TV e o relatório do que ela suporta (atualiza a cada 2s, com "Copiar tudo"),
"Rodar teste completo na TV" e "Recarregar app na TV". Aparelhos que saíram ficam em "Saíram recentemente" por 30 min,
com o log guardado: útil quando o app trava na TV.

O `tick` leva todos os aparelhos a cada segundo: bom até algumas centenas. Para a base inteira, agregue por região/ASN.
