'use strict';

const express = require('express');
const http = require('http');
const { Server } = require('socket.io');

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: process.env.CLIENT_ORIGIN || '*', methods: ['GET', 'POST'] },
  pingInterval: 25000,
  pingTimeout: 20000,
  connectTimeout: 30000
});

const PORT = Number(process.env.PORT) || 3000;
const waiting = new Map();       // queue key -> socket id
const playerMeta = new Map();     // socket id -> validated queue metadata
const playerRoom = new Map();     // socket id -> room id
const rooms = new Map();          // room id -> Set(socket ids)

app.get('/', (_req, res) => res.json({
  service: 'shogi-match-server',
  status: 'ok',
  online: io.engine.clientsCount,
  waiting: waiting.size,
  matches: rooms.size
}));
app.get('/health', (_req, res) => res.status(200).json({ status: 'ok' }));

function cleanProfile(value) {
  const p = value && typeof value === 'object' ? value : {};
  return {
    name: String(p.name || 'ゲスト').slice(0, 40),
    rate: Number.isFinite(Number(p.rate)) ? Number(p.rate) : 1000,
    rating: Number.isFinite(Number(p.rating)) ? Number(p.rating) : undefined,
    avatar: typeof p.avatar === 'string' ? p.avatar.slice(0, 1000) : undefined,
    rank: typeof p.rank === 'string' ? p.rank.slice(0, 40) : undefined,
    bio: typeof p.bio === 'string' ? p.bio.slice(0, 200) : undefined,
    isAdmin: !!p.isAdmin,
    shape: typeof p.shape === 'string' ? p.shape.slice(0, 20) : undefined
  };
}
function queueKey(meta) {
  const bucket = Math.floor(meta.rate / 200) * 200;
  return `${meta.mode}:${meta.timeLimit}:${bucket}`;
}
function removeFromQueue(id) {
  for (const [key, socketId] of waiting.entries()) {
    if (socketId === id) waiting.delete(key);
  }
}
function findOpponent(key, self) {
  const [mode, timeLimit, bucketText] = key.split(':');
  const bucket = Number(bucketText);
  for (const [candidateKey, candidateId] of waiting.entries()) {
    if (candidateId === self.id) continue;
    const candidate = playerMeta.get(candidateId);
    if (!candidate || !io.sockets.sockets.has(candidateId)) {
      waiting.delete(candidateKey);
      continue;
    }
    const [candidateMode, candidateTime, candidateBucketText] = candidateKey.split(':');
    if (candidateMode !== mode || candidateTime !== timeLimit) continue;
    if (Math.abs(Number(candidateBucketText) - bucket) <= 400) {
      return { key: candidateKey, id: candidateId, meta: candidate };
    }
  }
  return null;
}
function leaveMatch(id, notify = true) {
  removeFromQueue(id);
  const roomId = playerRoom.get(id);
  if (!roomId) return;
  const members = rooms.get(roomId);
  playerRoom.delete(id);
  if (members) {
    members.delete(id);
    for (const otherId of members) {
      playerRoom.delete(otherId);
      const other = io.sockets.sockets.get(otherId);
      if (notify && other) other.emit('match:opponent-left');
    }
    rooms.delete(roomId);
  }
  const socket = io.sockets.sockets.get(id);
  if (socket) socket.leave(roomId);
}
function startMatch(a, b, metaA, metaB) {
  const roomId = `shogi-${a.id}-${b.id}-${Date.now().toString(36)}`;
  const members = new Set([a.id, b.id]);
  rooms.set(roomId, members);
  playerRoom.set(a.id, roomId);
  playerRoom.set(b.id, roomId);
  a.join(roomId);
  b.join(roomId);

  // The frontend's existing PeerJS layer establishes the actual game connection.
  // The server only assigns the pair and shares the opponent's PeerJS ID.
  a.emit('match:found', {
    roomId, role: 'host', opponentPeerId: metaB.peerId,
    opponentProfile: metaB.profile, attempt: metaA.attempt
  });
  b.emit('match:found', {
    roomId, role: 'guest', opponentPeerId: metaA.peerId,
    opponentProfile: metaA.profile, attempt: metaB.attempt
  });
}

io.on('connection', (socket) => {
  io.emit('presence:count', io.engine.clientsCount);

  socket.on('match:queue', (raw = {}) => {
    // Repeated queue requests must not leave stale entries or old rooms behind.
    leaveMatch(socket.id, false);
    removeFromQueue(socket.id);

    const mode = raw.mode === 'voice' ? 'voice' : 'normal';
    const rate = Math.max(0, Math.min(3000, Number(raw.rate) || 1000));
    const timeLimit = Math.max(30, Math.min(3600, Number(raw.timeLimit) || 180));
    const peerId = typeof raw.peerId === 'string' ? raw.peerId.slice(0, 200) : '';
    if (!peerId) {
      socket.emit('match:error', { message: '対局用の接続IDを取得できませんでした。再読み込みしてください。' });
      return;
    }

    const meta = {
      mode, rate, timeLimit, peerId,
      profile: cleanProfile(raw.profile),
      attempt: Number.isFinite(Number(raw.attempt)) ? Number(raw.attempt) : 0
    };
    playerMeta.set(socket.id, meta);
    const key = queueKey(meta);
    const found = findOpponent(key, { id: socket.id, ...meta });

    if (!found) {
      waiting.set(key, socket.id);
      socket.emit('match:waiting', { message: '対戦相手を探しています...', attempt: meta.attempt });
      return;
    }

    waiting.delete(found.key);
    const opponent = io.sockets.sockets.get(found.id);
    if (!opponent || !opponent.connected) {
      waiting.set(key, socket.id);
      socket.emit('match:waiting', { message: '対戦相手を探しています...', attempt: meta.attempt });
      return;
    }
    startMatch(socket, opponent, meta, found.meta);
  });

  socket.on('match:cancel', () => {
    leaveMatch(socket.id, true);
    removeFromQueue(socket.id);
    socket.emit('match:cancelled');
  });

  socket.on('match:finish', () => {
    leaveMatch(socket.id, true);
  });

  socket.on('disconnect', () => {
    leaveMatch(socket.id, true);
    removeFromQueue(socket.id);
    playerMeta.delete(socket.id);
    io.emit('presence:count', io.engine.clientsCount);
  });
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`Shogi matchmaking server listening on ${PORT}`);
});
