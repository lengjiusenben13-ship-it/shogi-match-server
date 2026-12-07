'use strict';

const express = require('express');
const http = require('http');
const { Server } = require('socket.io');

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: process.env.CLIENT_ORIGIN || '*', methods: ['GET', 'POST'] },
  pingInterval: 25000,
  pingTimeout: 20000
});

const PORT = Number(process.env.PORT) || 3000;
const waiting = new Map(); // queue name -> socket id
const activeMatches = new Map(); // socket id -> room id
const profiles = new Map();

app.get('/', (_req, res) => {
  res.json({ service: 'shogi-match-server', status: 'ok', online: io.engine.clientsCount });
});
app.get('/health', (_req, res) => res.status(200).json({ status: 'ok' }));

function queueName(value) {
  const allowed = ['ranked', 'casual', 'beginner'];
  return allowed.includes(value) ? value : 'casual';
}
function removeFromQueue(socketId) {
  for (const [key, id] of waiting.entries()) {
    if (id === socketId) waiting.delete(key);
  }
}
function leaveMatch(socket) {
  const roomId = activeMatches.get(socket.id);
  if (!roomId) return;
  activeMatches.delete(socket.id);
  socket.leave(roomId);
  socket.to(roomId).emit('match:opponent-left', { message: '相手が接続を切りました' });
}
function startMatch(socket, opponent, mode) {
  const roomId = `match-${socket.id}-${opponent.id}`;
  activeMatches.set(socket.id, roomId);
  activeMatches.set(opponent.id, roomId);
  socket.join(roomId);
  opponent.join(roomId);
  const first = Math.random() < 0.5;
  io.to(roomId).emit('match:found', {
    roomId,
    mode,
    players: [
      { id: socket.id, profile: profiles.get(socket.id) || {}, sente: first },
      { id: opponent.id, profile: profiles.get(opponent.id) || {}, sente: !first }
    ]
  });
}

io.on('connection', (socket) => {
  socket.emit('server:ready', { id: socket.id, online: io.engine.clientsCount });
  io.emit('presence:count', { online: io.engine.clientsCount });

  socket.on('profile:update', (data = {}) => {
    profiles.set(socket.id, {
      name: String(data.name || 'ゲスト').slice(0, 24),
      rating: Number.isFinite(Number(data.rating)) ? Number(data.rating) : null,
      avatar: String(data.avatar || '').slice(0, 500)
    });
  });

  socket.on('match:queue', (data = {}) => {
    removeFromQueue(socket.id);
    leaveMatch(socket);
    const mode = queueName(data.mode);
    const opponentId = waiting.get(mode);
    const opponent = opponentId && io.sockets.sockets.get(opponentId);
    if (opponent && opponent.connected && opponent.id !== socket.id) {
      waiting.delete(mode);
      startMatch(socket, opponent, mode);
    } else {
      waiting.set(mode, socket.id);
      socket.emit('match:waiting', { mode, message: '対戦相手を探しています' });
    }
  });

  socket.on('match:cancel', () => {
    removeFromQueue(socket.id);
    leaveMatch(socket);
    socket.emit('match:cancelled');
  });

  // Relay game/chat/ticker events only to the player's current matched opponent.
  for (const eventName of ['game:state', 'game:move', 'game:chat', 'game:rematch', 'game:resign']) {
    socket.on(eventName, (payload) => {
      const roomId = activeMatches.get(socket.id);
      if (roomId) socket.to(roomId).emit(eventName, payload);
    });
  }

  socket.on('disconnect', () => {
    removeFromQueue(socket.id);
    leaveMatch(socket);
    profiles.delete(socket.id);
    io.emit('presence:count', { online: io.engine.clientsCount });
  });
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`Shogi matchmaking server listening on port ${PORT}`);
});
