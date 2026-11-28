# node-vless — pure Node.js VLESS + WebSocket server

A single self-contained file (`server.js`, **zero npm dependencies** — only
`node:http`, `node:net`, `node:crypto`) implementing the server side of the
fleet's standard node for platforms that accept only Node.js apps
(no Docker, no native binaries — e.g. Neon Functions, Dongee Live).

The WebSocket layer is a hand-written RFC 6455 server codec (SHA-1 accept key,
frame parser with masking, fragmentation/continuation reassembly,
ping→pong, close) — Node core has a WebSocket *client* but no server-side
WebSocketServer, so the handshake and frames are done manually on the raw
socket from `http`'s `upgrade` event.

## Run

```sh
UUID=<per-node-uuid> PORT=8080 WS_PATH=/ray node server.js
```

| Env       | Default  | Meaning                                             |
|-----------|----------|-----------------------------------------------------|
| `UUID`    | —        | **Required.** VLESS user UUID. Unset → the process exits immediately with an error (fail-closed, same discipline as the fleet image). |
| `PORT`    | `8080`   | Listen port.                                        |
| `WS_PATH` | `/ray`   | The only path that accepts a WebSocket upgrade.     |

Behavior:

- WebSocket upgrade is accepted **only** on `WS_PATH`; every other request —
  any other path, or a non-upgrade request — gets HTTP 404.
- VLESS header is parsed from the WS byte stream (it may arrive split across
  multiple WS messages; bytes are buffered until the full header parses).
  Version, 16-byte UUID (must equal `UUID`, mismatch → connection closed),
  addons length, command (TCP connect = 1 only; UDP is rejected), port, and
  address type (IPv4 / domain / IPv6) are all handled.
- After the header, the server opens a TCP connection to the target and pipes
  bytes both ways; the VLESS response header (`0x00 0x00`) is prepended to the
  first bytes sent back to the client.
- TLS is **not** terminated here — as with the fleet's PaaS nodes, the
  platform in front terminates TLS and forwards plain WS to this process.

Client side is a stock sing-box VLESS outbound, e.g.:

```json
{
  "type": "vless",
  "server": "<host>", "server_port": 443,
  "uuid": "<same UUID>",
  "tls": { "enabled": true },
  "transport": { "type": "ws", "path": "/ray" }
}
```

## Verified (2026-11-28, localhost only)

Test bench: Node v24.22.1; client = fleet sing-box 1.11.15
(`~/workspace/proxy-deploy/sing-box-1.11.15-linux-amd64/sing-box`) with a SOCKS
inbound and a VLESS/WS outbound (no TLS) to this server; target = local
`python3 -m http.server`.

- ✅ Fetch through the tunnel, IPv4 address type (`127.0.0.1` target)
- ✅ Fetch through the tunnel, domain address type (`localhost` target)
- ✅ Fetch through the tunnel, IPv6 address type (`[::1]` target)
- ✅ 100 KB body through the tunnel, byte-identical
- ✅ Wrong-UUID client → connection closed by the server (curl exit 52);
  server-side log confirms the mismatched UUID bytes were received and rejected
- ✅ VLESS header split across two WS messages (raw hand-rolled WS client) →
  parsed correctly; response carries the `00 00` VLESS response header
- ✅ Plain HTTP request to `WS_PATH`, and WS upgrade on a wrong path → 404
- ✅ `UUID` unset → process exits with `FATAL: UUID environment variable is not set`

⚠️ Test-method note for whoever re-runs this: this VM exports
`no_proxy=localhost,127.0.0.1,...`, and curl's `--noproxy '*'` *disables*
proxying entirely — either makes curl silently bypass the SOCKS proxy and
fetch the target directly, producing convincing false passes. Use
`curl --noproxy '' -x socks5h://127.0.0.1:<socks-port> ...` and, when in
doubt, confirm on the server side that the connection actually arrived.

<!-- Redeploy trigger 2026-11-28: UUID is already set in Remoud; trigger a fresh deployment. -->

