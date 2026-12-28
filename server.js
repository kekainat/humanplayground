'use strict';
// Комнаты с паролями + пересылка пакетов хост<->гости + раздача веб-версии игры.
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 10000;
const PUBLIC = path.join(__dirname, 'public');
const MAX_ROOMS = 100, MAX_PLAYERS = 8, MAX_PACKET = 1 << 20;
const TYPES = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.wasm': 'application/wasm', '.pck': 'application/octet-stream', '.png': 'image/png', '.jpg': 'image/jpeg', '.css': 'text/css; charset=utf-8' };

const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (url === '/healthz') return res.end('ok');
  if (url === '/play') { res.writeHead(301, { Location: '/play/' }); return res.end(); }
  const dl = url.match(/^\/download\/(ragdoll-(windows|linux)\.zip)$/);
  if (dl) return download(res, dl[1]);
  const file = path.join(PUBLIC, path.normalize(url.endsWith('/') ? url + 'index.html' : url));
  if (!file.startsWith(PUBLIC + path.sep)) { res.writeHead(403); return res.end(); }
  const accept = req.headers['accept-encoding'] || '';
  // файлы лежат сжатыми (.br/.gz): так они проходят лимит GitHub и быстро грузятся
  let pick = null;
  for (const [enc, ext] of [['br', '.br'], ['gzip', '.gz'], [null, '']]) {
    if ((!enc || accept.includes(enc)) && fs.existsSync(file + ext)) { pick = [enc, file + ext]; break; }
  }
  if (!pick && fs.existsSync(file + '.gz')) pick = ['gzip', file + '.gz'];
  if (!pick) { res.writeHead(404); return res.end('not found'); }
  const stat = fs.statSync(pick[1]);
  const etag = `"${stat.size}-${Math.floor(stat.mtimeMs)}"`;
  if (req.headers['if-none-match'] === etag) { res.writeHead(304); return res.end(); }
  const head = { 'Content-Type': TYPES[path.extname(file)] || 'application/octet-stream', 'Content-Length': stat.size, ETag: etag, 'Cache-Control': 'no-cache', Vary: 'Accept-Encoding' };
  if (pick[0]) head['Content-Encoding'] = pick[0];
  res.writeHead(200, head);
  fs.createReadStream(pick[1]).pipe(res);
});

// архивы игры разрезаны на куски < 25 МБ (лимит загрузки на GitHub), склеиваем при отдаче
function download(res, name) {
  const dir = path.join(PUBLIC, 'download');
  const parts = fs.existsSync(dir) ? fs.readdirSync(dir).filter(f => f.startsWith(name + '.')).sort() : [];
  if (!parts.length) { res.writeHead(404); return res.end('not found'); }
  const size = parts.reduce((n, f) => n + fs.statSync(path.join(dir, f)).size, 0);
  res.writeHead(200, { 'Content-Type': 'application/zip', 'Content-Length': size, 'Content-Disposition': `attachment; filename="${name}"` });
  const next = i => {
    if (i === parts.length) return res.end();
    const stream = fs.createReadStream(path.join(dir, parts[i]));
    stream.on('error', () => res.destroy());
    stream.on('end', () => next(i + 1));
    res.on('close', () => stream.destroy());
    stream.pipe(res, { end: false });
  };
  next(0);
}

const rooms = new Map();
const wss = new WebSocketServer({ server, maxPayload: MAX_PACKET });
const send = (ws, o) => ws.readyState === 1 && ws.send(JSON.stringify(o));
const clean = (s, n, d) => (String(s ?? '').replace(/[\u0000-\u001f]/g, '').trim().slice(0, n) || d);
const hash = (p, salt) => crypto.scryptSync(p, salt, 32);
const list = () => [...rooms.values()].map(r => ({ id: r.id, name: r.name, players: r.peers.size, max: r.max, locked: !!r.pass }));

function leave(ws) {
  const r = ws.room;
  if (!r) return;
  ws.room = null;
  r.peers.delete(ws.pid);
  if (ws.pid === 1) {              // ушёл хост — комната закрывается
    rooms.delete(r.id);
    for (const p of r.peers.values()) { p.room = null; send(p, { t: 'closed' }); }
  } else send(r.peers.get(1), { t: 'peer_leave', id: ws.pid });
}

function enter(ws, r, nick) {
  ws.room = r; ws.pid = r.next; r.next = r.next >= 255 ? 2 : r.next + 1;
  while (r.peers.has(r.next)) r.next = r.next >= 255 ? 2 : r.next + 1;
  ws.nick = nick; r.peers.set(ws.pid, ws);
  send(ws, { t: 'joined', you: ws.pid, room: r.name });
  if (ws.pid !== 1) send(r.peers.get(1), { t: 'peer_join', id: ws.pid, nick });
}

wss.on('connection', (ws, req) => {
  const ip = String(req.headers['x-forwarded-for'] || req.socket.remoteAddress).split(',')[0].trim();
  ws.alive = true; ws.room = null; ws.msgs = 0;
  ws.on('pong', () => { ws.alive = true; });
  ws.on('error', () => {});
  ws.on('close', () => leave(ws));
  ws.on('message', (data, binary) => {
    if (++ws.msgs > 1500) return ws.terminate();          // защита от флуда (за 10 с)
    if (binary) {
      const r = ws.room;
      if (!r || data.length < 2) return;
      if (ws.pid === 1) {                                 // хост: первый байт — кому (0 = всем)
        for (const [id, p] of r.peers) {
          if (id === 1 || (data[0] && data[0] !== id) || p.readyState !== 1) continue;
          if (p.bufferedAmount > 4 << 20) { p.terminate(); continue; }
          p.send(data.subarray(1), { binary: true });
        }
      } else if (data.length < 4096) {                    // гость -> хосту, подписываем номером
        const host = r.peers.get(1);
        const out = Buffer.from(data); out[0] = ws.pid;
        if (host && host.readyState === 1) host.send(out, { binary: true });
      }
      return;
    }
    let m;
    try { m = JSON.parse(data); } catch { return; }
    if (!m || typeof m !== 'object') return;
    const error = msg => send(ws, { t: 'error', msg });
    const nick = clean(m.nick, 16, 'Игрок');
    if (m.t === 'list') return send(ws, { t: 'rooms', rooms: list() });
    if (m.t === 'leave') return leave(ws);
    if (m.t === 'create') {
      leave(ws);
      if (rooms.size >= MAX_ROOMS) return error('Сервер переполнен');
      const salt = crypto.randomBytes(16);
      const password = String(m.password ?? '').slice(0, 64);
      const r = { id: crypto.randomBytes(4).toString('hex'), name: clean(m.name, 32, 'Комната ' + nick), salt,
        pass: password ? hash(password, salt) : null, max: Math.min(Math.max(m.max | 0 || 4, 2), MAX_PLAYERS), peers: new Map(), next: 1 };
      rooms.set(r.id, r);
      return enter(ws, r, nick);
    }
    if (m.t === 'join') {
      leave(ws);
      const r = rooms.get(String(m.id));
      if (!r) return error('Комната уже закрыта');
      if (r.peers.size >= r.max) return error('Комната заполнена');
      if (r.pass) {
        // не больше 10 неверных паролей в минуту с одного адреса
        const f = fails.get(ip) || 0;
        if (f >= 10) return error('Слишком много попыток, подождите минуту');
        if (!crypto.timingSafeEqual(r.pass, hash(String(m.password ?? '').slice(0, 64), r.salt))) {
          fails.set(ip, f + 1);
          return error('Неверный пароль');
        }
      }
      return enter(ws, r, nick);
    }
  });
});

const fails = new Map();
setInterval(() => fails.clear(), 60000);
setInterval(() => { for (const ws of wss.clients) ws.msgs = 0; }, 10000);
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false; ws.ping();
  }
}, 25000);

server.listen(PORT, '0.0.0.0', () => console.log('listening on ' + PORT));

// «бот» против засыпания: раз в 5 минут заходит на свой же сайт по внешнему адресу
const SELF = process.env.RENDER_EXTERNAL_URL;
if (SELF && process.env.KEEP_ALIVE !== 'off') setInterval(() => {
  fetch(SELF + '/healthz').then(r => console.log('keep-alive ' + r.status)).catch(e => console.log('keep-alive: ' + e.message));
}, 5 * 60 * 1000);
