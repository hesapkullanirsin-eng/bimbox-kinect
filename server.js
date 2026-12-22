const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const page = path.join(__dirname, 'index.html');

const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (url === '/ping') {
    res.writeHead(200, { 'Content-Type': 'text/plain', 'Cache-Control': 'no-store' });
    return res.end('kbs-ok');
  }
  if (url === '/' || url === '/index.html') {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
    return fs.createReadStream(page).pipe(res);
  }
  res.writeHead(404);
  res.end('Bulunamadi');
});

// 2 kişilik oda aktarımı
const rooms = new Map(); // kod -> { host, guest }
const send = (ws, msg) => { if (ws && ws.readyState === 1) ws.send(JSON.stringify(msg)); };
const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 64 * 1024 });

wss.on('connection', (ws) => {
  let code = null;
  const other = () => {
    const r = rooms.get(code);
    return r && (r.host === ws ? r.guest : r.host);
  };
  ws.on('message', (raw) => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    if (!m) return;
    if (m.t === 'host' && !code && typeof m.code === 'string') {
      if (rooms.has(m.code)) return send(ws, { t: 'err', e: 'unavailable-id' });
      code = m.code;
      rooms.set(code, { host: ws, guest: null });
      send(ws, { t: 'hosted' });
    } else if (m.t === 'join' && !code) {
      const r = rooms.get(m.code);
      if (!r) return send(ws, { t: 'err', e: 'peer-unavailable' });
      if (r.guest) return send(ws, { t: 'err', e: 'full' });
      code = m.code;
      r.guest = ws;
      send(r.host, { t: 'joined' });
      send(ws, { t: 'joined' });
    } else if (m.t === 'd') {
      send(other(), { t: 'd', d: m.d });
    }
  });
  ws.on('close', () => {
    const r = rooms.get(code);
    if (!r) return;
    send(other(), { t: 'bye' });
    if (r.host === ws) rooms.delete(code);
    else r.guest = null;
  });
  ws.on('error', () => {});
});

server.listen(process.env.PORT || 3000, '0.0.0.0', () => console.log('Sunucu hazır'));
