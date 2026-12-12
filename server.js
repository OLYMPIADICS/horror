// «Последняя орбита» — сервер: раздаёт игру из ./public и держит лобби/комнаты по WebSocket (/ws).
import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { randomBytes } from 'node:crypto';
import { WebSocketServer } from 'ws';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const PUBLIC = path.join(__dirname, 'public');
const PORT = Number(process.env.PORT) || 3000;
const MAX_PLAYERS = 4;
const CODE_ALPHABET = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';

const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.glb': 'model/gltf-binary',
  '.mp3': 'audio/mpeg',
  '.jpg': 'image/jpeg',
  '.png': 'image/png',
  '.svg': 'image/svg+xml',
  '.json': 'application/json',
  '.wasm': 'application/wasm',
};

// ---------- статика ----------
const server = http.createServer((req, res) => {
  let pathname;
  try {
    pathname = decodeURIComponent(new URL(req.url, 'http://x').pathname);
  } catch {
    res.writeHead(400).end('Bad request');
    return;
  }
  if (pathname === '/') pathname = '/index.html';
  const file = path.normalize(path.join(PUBLIC, pathname));
  if (!file.startsWith(PUBLIC + path.sep)) {
    res.writeHead(403).end('Forbidden');
    return;
  }
  fs.stat(file, (err, st) => {
    if (err || !st.isFile()) {
      res.writeHead(404).end('Not found');
      return;
    }
    const ext = path.extname(file).toLowerCase();
    res.writeHead(200, {
      'Content-Type': MIME[ext] || 'application/octet-stream',
      'Content-Length': st.size,
      'Cache-Control': pathname.startsWith('/assets/') || pathname.startsWith('/textures/') ? 'public, max-age=3600' : 'no-cache',
    });
    fs.createReadStream(file).pipe(res);
  });
});

// ---------- комнаты ----------
/** @type {Map<string, {code:string, hostId:string, players:Map<string, any>, started:boolean, phase:string}>} */
const rooms = new Map();

const newId = () => randomBytes(6).toString('hex');

function newCode() {
  for (let tries = 0; tries < 100; tries++) {
    let code = '';
    const bytes = randomBytes(5);
    for (let i = 0; i < 5; i++) code += CODE_ALPHABET[bytes[i] % CODE_ALPHABET.length];
    if (!rooms.has(code)) return code;
  }
  return null;
}

const cleanName = (name) =>
  String(name ?? '').replace(/[<>]/g, '').trim().slice(0, 16) || `ИНЖЕНЕР-${Math.floor(Math.random() * 90 + 10)}`;

const num = (v) => (Number.isFinite(v) ? v : 0);

function roomView(room) {
  return {
    code: room.code,
    hostId: room.hostId,
    started: room.started,
    phase: room.phase,
    players: [...room.players.values()].map((p) => ({ id: p.id, name: p.name, ready: p.ready })),
  };
}

function send(client, msg) {
  if (client.ws.readyState === 1) client.ws.send(JSON.stringify(msg));
}

function broadcast(room, msg, exceptId = null) {
  for (const p of room.players.values()) if (p.id !== exceptId) send(p, msg);
}

function pushLobby(room) {
  const view = roomView(room);
  for (const p of room.players.values()) send(p, { type: 'lobby', you: p.id, room: view });
}

function removeFromRoom(client) {
  const room = client.room;
  if (!room) return;
  client.room = null;
  client.ready = false;
  room.players.delete(client.id);
  if (room.players.size === 0) {
    rooms.delete(room.code);
    return;
  }
  if (room.hostId === client.id) room.hostId = room.players.keys().next().value; // новый хост = самый старый игрок
  broadcast(room, { type: 'player-left', id: client.id, name: client.name });
  pushLobby(room);
}

function joinRoom(client, room) {
  room.players.set(client.id, client);
  client.room = room;
  client.ready = false;
  send(client, { type: 'joined', you: client.id, room: roomView(room) });
  for (const p of room.players.values()) if (p.id !== client.id) send(p, { type: 'lobby', you: p.id, room: roomView(room) });
}

const handlers = {
  create(client, msg) {
    if (client.room) removeFromRoom(client);
    const code = newCode();
    if (!code) return send(client, { type: 'error', message: 'Не удалось создать комнату, попробуйте ещё раз' });
    client.name = cleanName(msg.name);
    const room = { code, hostId: client.id, players: new Map(), started: false, phase: 'lobby' };
    rooms.set(code, room);
    joinRoom(client, room);
  },

  join(client, msg) {
    if (client.room) removeFromRoom(client);
    const code = String(msg.code ?? '').trim().toUpperCase();
    const room = rooms.get(code);
    if (!room) return send(client, { type: 'error', message: 'КОМНАТА НЕ НАЙДЕНА' });
    if (room.started) return send(client, { type: 'error', message: 'МИССИЯ УЖЕ НАЧАЛАСЬ' });
    if (room.players.size >= MAX_PLAYERS) return send(client, { type: 'error', message: 'ЭКИПАЖ УКОМПЛЕКТОВАН (4/4)' });
    client.name = cleanName(msg.name);
    joinRoom(client, room);
  },

  ready(client, msg) {
    const room = client.room;
    if (!room || room.started) return;
    client.ready = !!msg.value;
    pushLobby(room);
  },

  start(client) {
    const room = client.room;
    if (!room || room.started || room.hostId !== client.id) return;
    if (![...room.players.values()].every((p) => p.ready)) {
      return send(client, { type: 'error', message: 'НЕ ВСЕ ГОТОВЫ' });
    }
    room.started = true;
    room.phase = 'hunt';
    const view = roomView(room);
    for (const p of room.players.values()) send(p, { type: 'start', you: p.id, room: view });
  },

  state(client, msg) {
    const room = client.room;
    if (!room || !room.started || !msg.state) return;
    const s = msg.state;
    broadcast(
      room,
      {
        type: 'state',
        id: client.id,
        state: {
          x: num(s.x), y: num(s.y), z: num(s.z), yaw: num(s.yaw),
          anim: typeof s.anim === 'string' ? s.anim.slice(0, 16) : 'Idle',
          noise: Math.min(1, Math.max(0, num(s.noise))),
        },
      },
      client.id,
    );
  },

  // монстром управляет только хост
  monster(client, msg) {
    const room = client.room;
    if (!room || !room.started || room.hostId !== client.id || !msg.state) return;
    broadcast(room, { type: 'monster', state: msg.state }, client.id);
  },

  caught(client, msg) {
    const room = client.room;
    if (!room || !room.started || room.hostId !== client.id) return;
    broadcast(room, { type: 'caught', id: String(msg.id ?? '') });
  },

  collect(client, msg) {
    const room = client.room;
    if (!room || !room.started) return;
    broadcast(room, { type: 'collect', id: client.id, index: msg.index }, client.id);
  },

  phase(client, msg) {
    const room = client.room;
    if (!room || !room.started || room.hostId !== client.id) return;
    room.phase = String(msg.phase ?? room.phase).slice(0, 16);
    broadcast(room, { type: 'phase', phase: room.phase, payload: msg.payload ?? {} }, client.id);
  },

  leave(client) {
    removeFromRoom(client);
  },
};

// ---------- WebSocket ----------
const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 8 * 1024 });

wss.on('connection', (ws) => {
  const client = { id: newId(), ws, name: 'ИНЖЕНЕР', room: null, ready: false, budget: 0, budgetAt: Date.now() };
  send(client, { type: 'welcome', id: client.id });

  ws.isAlive = true;
  ws.on('pong', () => (ws.isAlive = true));
  ws.on('message', (data) => {
    // простая защита от флуда: ~60 сообщений/сек в среднем
    const now = Date.now();
    client.budget = Math.max(0, client.budget - ((now - client.budgetAt) / 1000) * 60) + 1;
    client.budgetAt = now;
    if (client.budget > 240) return;

    let msg;
    try { msg = JSON.parse(data.toString()); } catch { return; }
    if (!msg || typeof msg.type !== 'string' || !Object.hasOwn(handlers, msg.type)) return;
    handlers[msg.type](client, msg);
  });
  ws.on('close', () => removeFromRoom(client));
  ws.on('error', () => {});
});

// убираем «мёртвые» соединения
setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) { ws.terminate(); continue; }
    ws.isAlive = false;
    ws.ping();
  }
}, 30000).unref();

server.listen(PORT, '0.0.0.0', () => {
  console.log(`Последняя орбита: http://localhost:${PORT}  (WebSocket: /ws)`);
});
