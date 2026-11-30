'use strict';
// VLESS over WebSocket server (TCP only, no UDP).
// Deploy on Render free tier: set env var UUID (a random UUID v4),
// start command: node server.js. Listens on process.env.PORT.
// Client link format (Shadowrocket / V2Ray clients):
//   vless://<UUID>@<host>:443?encryption=none&security=tls&sni=<host>&type=ws&host=<host>&path=%2F#<name>
const http = require('http');
const net = require('net');
const crypto = require('crypto');

const PORT = parseInt(process.env.PORT || '3000', 10);
const UUID_HEX = (process.env.UUID || '').replace(/-/g, '').toLowerCase();

if (!UUID_HEX || UUID_HEX.length !== 32) {
  console.error('UUID env var is missing or invalid (expected UUID v4)');
  process.exit(1);
}

function wsAcceptKey(key) {
  return crypto
    .createHash('sha1')
    .update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11')
    .digest('base64');
}

// Minimal WebSocket connection: frame parsing + sending.
class WsConn {
  constructor(socket) {
    this.socket = socket;
    this.buf = Buffer.alloc(0);
    this.fragments = [];
    this.onMessage = null;
    this.onClose = null;
    this.closed = false;
    socket.on('data', (chunk) => this.feed(chunk));
    socket.on('close', () => this.close());
    socket.on('error', () => this.close());
  }

  feed(chunk) {
    this.buf = Buffer.concat([this.buf, chunk]);
    for (;;) {
      const frame = this.tryParseFrame();
      if (!frame) return;
      if (frame.opcode === 0x9) {
        // ping -> pong
        this.sendFrame(frame.payload, 0xa);
        continue;
      }
      if (frame.opcode === 0x8) {
        this.close();
        return;
      }
      if (frame.opcode === 0xa) continue; // pong, ignore
      this.fragments.push(frame.payload);
      if (frame.fin) {
        const msg = Buffer.concat(this.fragments);
        this.fragments = [];
        if (this.onMessage) this.onMessage(msg);
      }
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
      len = b.readUInt16BE(off);
      off += 2;
    } else if (len === 127) {
      if (b.length < off + 8) return null;
      len = Number(b.readBigUInt64BE(off));
      off += 8;
    }
    let mask;
    if (masked) {
      if (b.length < off + 4) return null;
      mask = b.slice(off, off + 4);
      off += 4;
    }
    if (b.length < off + len) return null;
    let payload = b.slice(off, off + len);
    if (masked) {
      payload = Buffer.from(payload);
      for (let i = 0; i < payload.length; i++) payload[i] ^= mask[i % 4];
    }
    this.buf = b.slice(off + len);
    return { fin, opcode, payload };
  }

  sendFrame(payload, opcode) {
    if (this.closed) return;
    const len = payload.length;
    let header;
    if (len < 126) {
      header = Buffer.from([0x80 | opcode, len]);
    } else if (len < 65536) {
      header = Buffer.alloc(4);
      header[0] = 0x80 | opcode;
      header[1] = 126;
      header.writeUInt16BE(len, 2);
    } else {
      header = Buffer.alloc(10);
      header[0] = 0x80 | opcode;
      header[1] = 127;
      header.writeBigUInt64BE(BigInt(len), 2);
    }
    try {
      this.socket.write(Buffer.concat([header, payload]));
    } catch {}
  }

  send(data) {
    this.sendFrame(data, 0x02);
  }

  close() {
    if (this.closed) return;
    this.closed = true;
    try {
      this.socket.destroy();
    } catch {}
    if (this.onClose) this.onClose();
  }
}

// One WebSocket connection = one VLESS session.
function handleSession(ws) {
  let buf = Buffer.alloc(0);
  let stage = 'header';
  let remote = null;
  let done = false;

  const cleanup = () => {
    if (done) return;
    done = true;
    try {
      if (remote) remote.destroy();
    } catch {}
    try {
      ws.close();
    } catch {}
  };
  ws.onClose = cleanup;

  ws.onMessage = (msg) => {
    if (done) return;
    buf = Buffer.concat([buf, msg]);
    try {
      processBuf();
    } catch {
      cleanup();
    }
  };

  function processBuf() {
    if (stage === 'header') {
      if (buf.length < 24) return;
      if (buf.slice(1, 17).toString('hex') !== UUID_HEX) return cleanup();
      const optLen = buf[17];
      const off = 18 + optLen;
      if (buf.length < off + 4) return;
      const cmd = buf[off];
      if (cmd !== 1) return cleanup(); // TCP only
      const port = buf.readUInt16BE(off + 1);
      const atyp = buf[off + 3];
      let p = off + 4;
      let host;
      if (atyp === 1) {
        if (buf.length < p + 4) return;
        host = [...buf.slice(p, p + 4)].join('.');
        p += 4;
      } else if (atyp === 2) {
        if (buf.length < p + 1) return;
        const len = buf[p];
        p += 1;
        if (buf.length < p + len) return;
        host = buf.slice(p, p + len).toString();
        p += len;
      } else if (atyp === 3) {
        if (buf.length < p + 16) return;
        const parts = [];
        for (let i = 0; i < 16; i += 2) parts.push(buf.readUInt16BE(p + i).toString(16));
        host = parts.join(':');
        p += 16;
      } else {
        return cleanup();
      }
      const rest = buf.slice(p);
      buf = Buffer.alloc(0);
      stage = 'relay';
      remote = net.connect(port, host, () => {
        ws.send(Buffer.from([0, 0]));
        if (rest.length) remote.write(rest);
      });
      remote.on('data', (d) => {
        if (!done) ws.send(d);
      });
      remote.on('close', cleanup);
      remote.on('error', cleanup);
    } else if (stage === 'relay') {
      if (buf.length && remote) {
        try {
          remote.write(buf);
        } catch {
          return cleanup();
        }
        buf = Buffer.alloc(0);
      }
    }
  }
}

const server = http.createServer((req, res) => {
  if (req.url === '/' || req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('ok');
  } else {
    res.writeHead(404, { 'Content-Type': 'text/plain' });
    res.end('Not Found');
  }
});

server.on('upgrade', (req, socket, head) => {
  const key = req.headers['sec-websocket-key'];
  const upgrade = (req.headers.upgrade || '').toLowerCase();
  if (!key || upgrade !== 'websocket') {
    socket.write('HTTP/1.1 400 Bad Request\r\n\r\n');
    socket.destroy();
    return;
  }
  socket.write(
    'HTTP/1.1 101 Switching Protocols\r\n' +
      'Upgrade: websocket\r\n' +
      'Connection: Upgrade\r\n' +
      `Sec-WebSocket-Accept: ${wsAcceptKey(key)}\r\n\r\n`
  );
  const ws = new WsConn(socket);
  if (head && head.length) ws.feed(head);
  handleSession(ws);
});

server.on('clientError', (err, socket) => {
  try {
    socket.end('HTTP/1.1 400 Bad Request\r\n\r\n');
  } catch {}
});

process.on('uncaughtException', (err) => {
  console.error('uncaughtException:', err && err.message);
});

server.listen(PORT, () => {
  console.log(`vless server listening on port ${PORT}`);
});
