'use strict';
/*
 * node-vless — minimal VLESS + WebSocket server in pure Node.js.
 * No npm dependencies; only node: builtins (http, net, crypto).
 *
 * Env:
 *   UUIDS    (preferred) — comma-separated VLESS user UUIDs; any one is accepted.
 *   UUID     (required if UUIDS unset) — single VLESS user UUID (fallback).
 *            Neither set -> exit immediately (fail-closed).
 *   PORT     (default 8080) — listen port.
 *   WS_PATH  (default /ray) — the ONLY path that accepts a WebSocket upgrade.
 *
 * Interop target: stock sing-box client, VLESS outbound, ws transport, no TLS
 * (TLS, when needed, is terminated by the platform in front of this process).
 */

const http = require('node:http');
const net = require('node:net');
const crypto = require('node:crypto');

const PORT = parseInt(process.env.PORT || '8080', 10);
const WS_PATH = process.env.WS_PATH || '/ray';
// Multi-user: UUIDS (comma-separated) takes precedence; falls back to the
// single UUID. Same convention as the fleet's sing-box entrypoint.
const UUIDS_RAW = process.env.UUIDS || process.env.UUID;

if (!UUIDS_RAW) {
  console.error('FATAL: neither UUIDS nor UUID environment variable is set — refusing to start (fail-closed).');
  process.exit(1);
}

function parseUUID(s) {
  const hex = String(s).replace(/-/g, '').toLowerCase();
  if (!/^[0-9a-f]{32}$/.test(hex)) {
    console.error(`FATAL: "${s}" is not a valid UUID string.`);
    process.exit(1);
  }
  return Buffer.from(hex, 'hex');
}
const UUID_BUFS = UUIDS_RAW.split(',')
  .map((s) => s.trim())
  .filter(Boolean)
  .map(parseUUID);
if (!UUID_BUFS.length) {
  console.error('FATAL: no valid UUIDs configured — refusing to start (fail-closed).');
  process.exit(1);
}

/* ------------------------------------------------------------------ *
 * RFC 6455 server-side codec
 * ------------------------------------------------------------------ */
const WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

function wsAccept(key) {
  return crypto.createHash('sha1').update(key + WS_GUID).digest('base64');
}

// Encode one server->client frame (never masked).
function encodeFrame(opcode, payload) {
  const len = payload.length;
  let head;
  if (len < 126) {
    head = Buffer.allocUnsafe(2);
    head[1] = len;
  } else if (len < 65536) {
    head = Buffer.allocUnsafe(4);
    head[1] = 126;
    head.writeUInt16BE(len, 2);
  } else {
    head = Buffer.allocUnsafe(10);
    head[1] = 127;
    head.writeBigUInt64BE(BigInt(len), 2);
  }
  head[0] = 0x80 | opcode; // FIN set
  return Buffer.concat([head, payload]);
}

/*
 * Incremental frame parser. Calls onMessage(payloadBuffer) for each complete
 * (reassembled) data message, onPing(payload), onClose().
 * Client frames MUST be masked per RFC; we unmask and also tolerate unmasked.
 */
class FrameParser {
  constructor({ onMessage, onPing, onClose }) {
    this.buf = Buffer.alloc(0);
    this.fragOp = -1;          // opcode of fragmented message in progress
    this.fragChunks = [];
    this.onMessage = onMessage;
    this.onPing = onPing;
    this.onClose = onClose;
    this.closed = false;
  }

  push(chunk) {
    if (this.closed) return;
    this.buf = this.buf.length ? Buffer.concat([this.buf, chunk]) : chunk;
    for (;;) {
      const frame = this.tryParseFrame();
      if (!frame) return;
      const { fin, opcode, payload } = frame;
      if (opcode === 0x8) { // close
        this.closed = true;
        this.onClose();
        return;
      }
      if (opcode === 0x9) { this.onPing(payload); continue; }
      if (opcode === 0xA) { continue; } // pong: ignore
      if (opcode === 0x0) { // continuation
        if (this.fragOp === -1) { this.closed = true; this.onClose(); return; }
        this.fragChunks.push(payload);
        if (fin) {
          const full = Buffer.concat(this.fragChunks);
          const op = this.fragOp;
          this.fragOp = -1; this.fragChunks = [];
          this.onMessage(op, full);
        }
        continue;
      }
      // data frame: 0x1 text, 0x2 binary
      if (!fin) {
        this.fragOp = opcode;
        this.fragChunks = [payload];
        continue;
      }
      this.onMessage(opcode, payload);
    }
  }

  tryParseFrame() {
    const b = this.buf;
    if (b.length < 2) return null;
    const fin = (b[0] & 0x80) !== 0;
    const opcode = b[0] & 0x0f;
    const masked = (b[1] & 0x80) !== 0;
    let len = b[1] & 0x7f;
    let off = 2;
    if (len === 126) {
      if (b.length < off + 2) return null;
      len = b.readUInt16BE(off); off += 2;
    } else if (len === 127) {
      if (b.length < off + 8) return null;
      const big = b.readBigUInt64BE(off); off += 8;
      if (big > BigInt(64 * 1024 * 1024)) { this.closed = true; this.onClose(); return null; }
      len = Number(big);
    }
    let maskKey = null;
    if (masked) {
      if (b.length < off + 4) return null;
      maskKey = b.subarray(off, off + 4); off += 4;
    }
    if (b.length < off + len) return null;
    let payload = b.subarray(off, off + len);
    if (masked) {
      const out = Buffer.allocUnsafe(len);
      for (let i = 0; i < len; i++) out[i] = payload[i] ^ maskKey[i & 3];
      payload = out;
    } else {
      payload = Buffer.from(payload);
    }
    this.buf = b.subarray(off + len);
    return { fin, opcode, payload };
  }
}

/* ------------------------------------------------------------------ *
 * VLESS header parsing (streaming: header may arrive split across
 * multiple WS messages, so we buffer until it parses completely).
 *
 * Layout: ver(1) uuid(16) addonsLen(1) addons(N) cmd(1) port(2 BE)
 *         addrType(1) addr(4 | 1+len | 16)
 * Returns { consumed, host, port } or null if more bytes are needed.
 * Throws on protocol errors.
 * ------------------------------------------------------------------ */
function parseVlessHeader(buf) {
  if (buf.length < 1 + 16 + 1) return null;
  if (buf[0] !== 0) throw new Error('bad vless version');
  const uuid = buf.subarray(1, 17);
  if (!UUID_BUFS.some((b) => uuid.equals(b))) throw new Error('uuid mismatch');
  const addonsLen = buf[17];
  let off = 18 + addonsLen;
  if (buf.length < off + 1 + 2 + 1) return null;
  const cmd = buf[off]; off += 1;
  if (cmd !== 1) throw new Error('unsupported command ' + cmd); // TCP only
  const port = buf.readUInt16BE(off); off += 2;
  const atype = buf[off]; off += 1;
  let host;
  if (atype === 1) { // IPv4
    if (buf.length < off + 4) return null;
    host = `${buf[off]}.${buf[off + 1]}.${buf[off + 2]}.${buf[off + 3]}`;
    off += 4;
  } else if (atype === 2) { // domain
    if (buf.length < off + 1) return null;
    const dlen = buf[off]; off += 1;
    if (buf.length < off + dlen) return null;
    host = buf.subarray(off, off + dlen).toString('utf8');
    off += dlen;
  } else if (atype === 3) { // IPv6
    if (buf.length < off + 16) return null;
    const parts = [];
    for (let i = 0; i < 16; i += 2) parts.push(buf.readUInt16BE(off + i).toString(16));
    host = parts.join(':');
    off += 16;
  } else {
    throw new Error('bad address type ' + atype);
  }
  return { consumed: off, host, port };
}

/* ------------------------------------------------------------------ *
 * Per-connection bridging: WS byte stream <-> target TCP socket
 * ------------------------------------------------------------------ */
function handleWs(socket, head) {
  let target = null;
  let headerBuf = Buffer.alloc(0);
  let established = false;
  let responseHeaderSent = false;
  let dead = false;

  const sendFrame = (opcode, payload) => {
    if (!dead && socket.writable) socket.write(encodeFrame(opcode, payload));
  };

  const cleanup = () => {
    if (dead) return;
    dead = true;
    if (target) { try { target.destroy(); } catch {} target = null; }
    if (socket.writable) {
      try { socket.write(encodeFrame(0x8, Buffer.alloc(0))); } catch {}
    }
    try { socket.end(); } catch {}
  };

  const parser = new FrameParser({
    onPing: (payload) => sendFrame(0xA, payload), // pong echoes payload
    onClose: () => {
      if (target) { try { target.destroy(); } catch {} target = null; }
      dead = true;
      try { socket.end(); } catch {}
    },
    onMessage: (_op, data) => {
      if (dead) return;
      if (established) {
        if (target && target.writable) target.write(data);
        return;
      }
      // Still collecting the VLESS header.
      headerBuf = headerBuf.length ? Buffer.concat([headerBuf, data]) : data;
      let parsed;
      try {
        parsed = parseVlessHeader(headerBuf);
      } catch (e) {
        cleanup(); // includes UUID mismatch -> close
        return;
      }
      if (!parsed) return; // need more bytes
      established = true;
      const rest = headerBuf.subarray(parsed.consumed);
      headerBuf = Buffer.alloc(0);
      target = net.connect({ host: parsed.host, port: parsed.port }, () => {
        if (rest.length && target.writable) target.write(rest);
      });
      target.on('data', (chunk) => {
        if (dead) return;
        if (!responseHeaderSent) {
          responseHeaderSent = true;
          // VLESS response header: version(0) + addon length(0)
          sendFrame(0x2, Buffer.concat([Buffer.from([0, 0]), chunk]));
        } else {
          sendFrame(0x2, chunk);
        }
      });
      target.on('error', () => cleanup());
      target.on('close', () => cleanup());
    },
  });

  if (head && head.length) parser.push(head);
  socket.on('data', (chunk) => {
    try { parser.push(chunk); } catch { cleanup(); }
  });
  socket.on('error', () => {
    if (target) { try { target.destroy(); } catch {} }
    dead = true;
  });
  socket.on('close', () => {
    if (target) { try { target.destroy(); } catch {} }
    dead = true;
  });
}

/* ------------------------------------------------------------------ *
 * HTTP server: everything is 404 except a WS upgrade on WS_PATH.
 * ------------------------------------------------------------------ */
const server = http.createServer((req, res) => {
  res.writeHead(404, { 'Content-Type': 'text/plain' });
  res.end('404 Not Found\n');
});

server.on('upgrade', (req, socket, head) => {
  let pathname;
  try {
    pathname = new URL(req.url, 'http://localhost').pathname;
  } catch {
    pathname = req.url;
  }
  const key = req.headers['sec-websocket-key'];
  const upgradeOk = (req.headers.upgrade || '').toLowerCase() === 'websocket';
  if (pathname !== WS_PATH || !upgradeOk || !key) {
    socket.write('HTTP/1.1 404 Not Found\r\nConnection: close\r\nContent-Length: 0\r\n\r\n');
    socket.destroy();
    return;
  }
  const accept = wsAccept(key);
  socket.write(
    'HTTP/1.1 101 Switching Protocols\r\n' +
    'Upgrade: websocket\r\n' +
    'Connection: Upgrade\r\n' +
    `Sec-WebSocket-Accept: ${accept}\r\n` +
    '\r\n'
  );
  socket.setNoDelay(true);
  handleWs(socket, head);
});

server.listen(PORT, () => {
  console.log(`node-vless listening on :${PORT} path ${WS_PATH} users ${UUID_BUFS.length}`);
});
