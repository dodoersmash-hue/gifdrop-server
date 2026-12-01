'use strict';
// GifDrop - server dei canali.
// Inoltra ogni "lancio" (GIF, video, suono) e i messaggi di chat a tutti i membri del canale,
// mittente compreso, così tutti gli schermi partono dallo stesso messaggio.
// Non salva nulla su disco: canali e ultimi 50 messaggi vivono solo in memoria.

const http = require('http');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT) || 8787;
const MAX_MEMBERS = 25;
const CHAT_KEEP = 50;
const KINDS = new Set(['gif', 'video', 'audio', 'youtube', 'sticker']);
const ALLOW_MODES = new Set(['all', 'gif', 'gif-audio']);
const CODE_ALPHABET = 'ABCDEFGHJKMNPQRSTUVWXYZ23456789';
// Sticker personali: il file viaggia nel messaggio e viene solo inoltrato, mai salvato.
const STICKER_MIME = new Set(['image/png', 'image/gif', 'image/webp', 'image/jpeg']);
const STICKER_MAX = 3 * 1024 * 1024;
const STICKER_BYTES_PER_MIN = 25 * 1024 * 1024;

const rooms = new Map();

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
  res.end(`GifDrop server attivo - canali: ${rooms.size}\n`);
});
const wss = new WebSocketServer({ server, maxPayload: 6 * 1024 * 1024 });

function newCode() {
  for (;;) {
    let c = '';
    for (let i = 0; i < 6; i++) c += CODE_ALPHABET[crypto.randomInt(CODE_ALPHABET.length)];
    if (!rooms.has(c)) return c;
  }
}

function clean(s, max) {
  return String(s == null ? '' : s).replace(/[\u0000-\u001f\u007f]/g, ' ').trim().slice(0, max);
}

function send(ws, msg) {
  if (ws.readyState === 1) ws.send(JSON.stringify(msg));
}

function broadcast(room, msg) {
  const raw = JSON.stringify(msg);
  for (const c of room.clients) if (c.readyState === 1) c.send(raw);
}

function memberList(room) {
  return [...room.clients].map((c) => ({ id: c.id, name: c.name }));
}

function pushChat(room, entry) {
  room.chat.push(entry);
  if (room.chat.length > CHAT_KEEP) room.chat.splice(0, room.chat.length - CHAT_KEEP);
}

function roomInfo(room) {
  return { code: room.code, owner: room.owner, allow: room.allow, hasPassword: !!room.password, members: memberList(room) };
}

function system(room, text) {
  const entry = { t: 'sys', text, at: Date.now() };
  pushChat(room, entry);
  broadcast(room, { type: 'chat', entry });
}

function leave(ws, quiet) {
  const room = ws.room;
  if (!room) return;
  room.clients.delete(ws);
  ws.room = null;
  if (room.clients.size === 0) {
    rooms.delete(room.code);
    return;
  }
  if (room.owner === ws.id) room.owner = [...room.clients][0].id;
  broadcast(room, { type: 'members', ...roomInfo(room) });
  if (!quiet) system(room, `${ws.name} è uscito`);
}

function join(ws, room) {
  if (ws.room === room) return;
  leave(ws);
  room.clients.add(ws);
  ws.room = room;
  send(ws, { type: 'joined', you: ws.id, chat: room.chat, ...roomInfo(room) });
  broadcast(room, { type: 'members', ...roomInfo(room) });
  system(room, `${ws.name} è entrato`);
}

// Limite semplice: al massimo `max` azioni ogni `ms` millisecondi.
function limited(ws, key, max, ms) {
  const now = Date.now();
  const list = (ws.rate[key] = (ws.rate[key] || []).filter((t) => now - t < ms));
  if (list.length >= max) return true;
  list.push(now);
  return false;
}

// Quanti byte di sticker ha inviato questa persona nell'ultimo minuto.
function tooManyBytes(ws, n) {
  const now = Date.now();
  ws.bytes = (ws.bytes || []).filter((b) => now - b.t < 60000);
  const sum = ws.bytes.reduce((a, b) => a + b.n, 0);
  if (sum + n > STICKER_BYTES_PER_MIN) return true;
  ws.bytes.push({ t: now, n });
  return false;
}

function validItem(it) {
  if (!it || typeof it !== 'object' || !KINDS.has(it.kind)) return null;
  if (it.kind === 'sticker') {
    if (!/^[a-f0-9]{64}$/.test(String(it.hash || '')) || !STICKER_MIME.has(it.mime)) return null;
    return { kind: 'sticker', hash: it.hash, mime: it.mime, title: clean(it.title, 60) || 'Sticker', source: 'Sticker' };
  }
  const url = String(it.url || '');
  if (url.length > 2048 || !/^https?:\/\//i.test(url)) return null;
  const out = { kind: it.kind, url, title: clean(it.title, 120), source: clean(it.source, 30) };
  if (typeof it.thumb === 'string' && /^https?:\/\//i.test(it.thumb) && it.thumb.length <= 2048) out.thumb = it.thumb;
  if (it.kind === 'youtube') {
    if (!/^[\w-]{11}$/.test(String(it.videoId || ''))) return null;
    out.videoId = it.videoId;
    out.start = Math.max(0, parseInt(it.start, 10) || 0);
  }
  if (it.soundOnly && it.kind !== 'gif') out.soundOnly = true;
  return out;
}

function allowed(room, ws, item) {
  if (room.owner === ws.id || room.allow === 'all') return true;
  const image = item.kind === 'gif' || item.kind === 'sticker';
  if (room.allow === 'gif') return image;
  if (room.allow === 'gif-audio') return image || item.kind === 'audio';
  return true;
}

wss.on('connection', (ws) => {
  ws.id = crypto.randomBytes(6).toString('hex');
  ws.name = 'Anonimo';
  ws.room = null;
  ws.rate = {};
  ws.alive = true;
  ws.on('pong', () => (ws.alive = true));
  send(ws, { type: 'welcome', id: ws.id });

  ws.on('message', (raw) => {
    let m;
    try {
      m = JSON.parse(raw.toString());
    } catch {
      return;
    }
    if (!m || typeof m !== 'object') return;
    const room = ws.room;

    switch (m.type) {
      case 'hello': {
        ws.name = clean(m.name, 24) || 'Anonimo';
        if (room) broadcast(room, { type: 'members', ...roomInfo(room) });
        break;
      }
      case 'create': {
        if (limited(ws, 'room', 5, 60000)) return send(ws, { type: 'error', message: 'Troppi canali creati, aspetta un minuto' });
        const r = { code: newCode(), owner: ws.id, clients: new Set(), chat: [], allow: 'all', password: clean(m.password, 64) || null };
        rooms.set(r.code, r);
        join(ws, r);
        break;
      }
      case 'join': {
        if (limited(ws, 'join', 10, 60000)) return send(ws, { type: 'error', code: 'join-failed', message: 'Troppi tentativi, aspetta un minuto' });
        const r = rooms.get(clean(m.code, 12).toUpperCase());
        if (!r) return send(ws, { type: 'error', code: 'join-failed', message: 'Canale non trovato (forse è vuoto e si è chiuso)' });
        if (r.password && clean(m.password, 64) !== r.password) return send(ws, { type: 'error', code: 'join-failed', message: 'Password del canale sbagliata' });
        if (r.clients.size >= MAX_MEMBERS && !r.clients.has(ws)) return send(ws, { type: 'error', code: 'join-failed', message: 'Il canale è pieno' });
        join(ws, r);
        break;
      }
      case 'leave': {
        leave(ws);
        send(ws, { type: 'left' });
        break;
      }
      case 'play': {
        if (!room) return send(ws, { type: 'error', message: 'Non sei in un canale' });
        if (limited(ws, 'play', 6, 10000)) return send(ws, { type: 'error', message: 'Piano! Troppi lanci in pochi secondi' });
        const item = validItem(m.item);
        if (!item) return send(ws, { type: 'error', message: 'Contenuto non valido' });
        if (!allowed(room, ws, item)) return send(ws, { type: 'error', message: 'Il proprietario del canale non permette questo tipo di contenuto' });
        let data = null;
        if (item.kind === 'sticker') {
          if (typeof m.data !== 'string' || m.data.length > Math.ceil(STICKER_MAX / 3) * 4 + 4) {
            return send(ws, { type: 'error', message: 'Sticker troppo grande (massimo 3 MB)' });
          }
          const buf = Buffer.from(m.data, 'base64');
          if (!buf.length || buf.length > STICKER_MAX || crypto.createHash('sha256').update(buf).digest('hex') !== item.hash) {
            return send(ws, { type: 'error', message: 'Sticker non valido' });
          }
          if (tooManyBytes(ws, buf.length)) return send(ws, { type: 'error', message: 'Troppi sticker in un minuto, aspetta un attimo' });
          data = m.data;
        }
        const from = { id: ws.id, name: ws.name };
        const at = Date.now();
        pushChat(room, { t: 'play', from, item, at }); // nella cronologia mai il file, solo i dati
        const msg = { type: 'play', from, item, at };
        if (!data) {
          broadcast(room, msg);
        } else {
          // il mittente ha già il file: a lui arriva il messaggio senza
          const withData = JSON.stringify({ ...msg, data });
          const without = JSON.stringify(msg);
          for (const c of room.clients) if (c.readyState === 1) c.send(c === ws ? without : withData);
        }
        break;
      }
      case 'chat': {
        if (!room) return;
        const text = clean(m.text, 500);
        if (!text) return;
        if (limited(ws, 'chat', 10, 10000)) return send(ws, { type: 'error', message: 'Stai scrivendo troppo in fretta' });
        const entry = { t: 'msg', from: { id: ws.id, name: ws.name }, text, at: Date.now() };
        pushChat(room, entry);
        broadcast(room, { type: 'chat', entry });
        break;
      }
      case 'kick': {
        if (!room || room.owner !== ws.id) return;
        const target = [...room.clients].find((c) => c.id === m.id);
        if (!target || target === ws) return;
        leave(target, true);
        send(target, { type: 'kicked' });
        system(room, `${target.name} è stato rimosso`);
        break;
      }
      case 'set-allow': {
        if (!room || room.owner !== ws.id || !ALLOW_MODES.has(m.allow)) return;
        room.allow = m.allow;
        broadcast(room, { type: 'members', ...roomInfo(room) });
        break;
      }
      case 'close-all': {
        if (!room || room.owner !== ws.id) return;
        broadcast(room, { type: 'close-all', by: ws.name });
        break;
      }
      case 'ping':
        send(ws, { type: 'pong' });
        break;
    }
  });

  ws.on('close', () => leave(ws));
  ws.on('error', () => {});
});

// Chiude le connessioni morte.
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) {
      ws.terminate();
      continue;
    }
    ws.alive = false;
    try {
      ws.ping();
    } catch {}
  }
}, 30000).unref();

server.listen(PORT, () => console.log(`GifDrop server in ascolto sulla porta ${PORT}`));
