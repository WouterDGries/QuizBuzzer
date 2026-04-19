const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const path = require('path');
const crypto = require('crypto');

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  pingTimeout: 30000,
  pingInterval: 10000,
});

//const PORT = 3000;
const PORT = process.env.PORT || 3000;

let gameState = {
  phase: 'waiting',
  timerDuration: 30,
  timeLeft: 0,
  question: '',
  players: {},    
  answers: {},    
  timerInterval: null,
};

const socketToSession = {};
const disconnectTimers = {};

app.get('/', (req, res) => res.sendFile(path.join(__dirname, 'index.html')));
app.get('/host', (req, res) => res.sendFile(path.join(__dirname, 'host.html')));

io.on('connection', (socket) => {
  socket.emit('state_update', buildState());

  socket.on('player_join', ({ name }) => {
    const trimmedName = name.trim();
    if (!trimmedName) return;
    const existing = Object.values(gameState.players).find(p => p.name.toLowerCase() === trimmedName.toLowerCase());
    if (existing) {
      socket.emit('join_error', { message: "Name taken. Use 'Join Existing' if it's you." });
      return;
    }
    const sessionToken = crypto.randomBytes(16).toString('hex');
    gameState.players[sessionToken] = {
      name: trimmedName,
      score: 0,
      lastCorrect: false,
      lastPoints: 0,
      socketId: socket.id,
      isLocked: false,
      rejoinRequest: false
    };
    socketToSession[socket.id] = sessionToken;
    socket.emit('session_created', { sessionToken, name: trimmedName });
    broadcastToAll();
  });

  socket.on('request_rejoin', ({ token }) => {
    const sessionToken = token;
    if (!sessionToken || !gameState.players[sessionToken]) {
      socket.emit('join_error', { message: "Session expired. Please join again." });
      return;
    }
    const player = gameState.players[sessionToken];
    if (disconnectTimers[sessionToken]) {
      clearTimeout(disconnectTimers[sessionToken]);
      delete disconnectTimers[sessionToken];
    }

    if (player.isLocked) {
      player.rejoinRequest = true;
      player.pendingSocketId = socket.id;
      socket.emit('rejoin_pending', { name: player.name });
      broadcastToAll();
      return;
    }

    player.socketId = socket.id;
    socketToSession[socket.id] = sessionToken;
    socket.emit('rejoin_success', { sessionToken, name: player.name });
    broadcastToAll();
  });

  socket.on('player_cheating', () => {
    const sessionToken = socketToSession[socket.id];
    if (sessionToken && gameState.players[sessionToken]) {
      const name = gameState.players[sessionToken].name;
      io.emit('host_notification', { message: `⚠️ ${name} verliet het tabblad!` });
    }
  });

  socket.on('approve_rejoin', ({ sessionToken }) => {
    const player = gameState.players[sessionToken];
    if (player && player.isLocked && player.pendingSocketId) {
      player.isLocked = false;
      player.rejoinRequest = false;
      player.socketId = player.pendingSocketId;
      socketToSession[player.socketId] = sessionToken;
      const targetSocket = io.sockets.sockets.get(player.pendingSocketId);
      if (targetSocket) {
        targetSocket.emit('rejoin_success', { sessionToken, name: player.name });
      }
      player.pendingSocketId = null;
      broadcastToAll();
    }
  });

  socket.on('unlock_player', ({ sessionToken }) => {
    if (gameState.players[sessionToken]) {
      gameState.players[sessionToken].isLocked = false;
      gameState.players[sessionToken].rejoinRequest = false;
      broadcastToAll();
    }
  });

  socket.on('submit_answer', ({ answer }) => {
    const sessionToken = socketToSession[socket.id];
    if (!sessionToken || !gameState.players[sessionToken] || gameState.phase !== 'active') return;
    if (gameState.answers[sessionToken]) return;
    gameState.answers[sessionToken] = { answer: answer.trim(), submittedAt: Date.now() };
    broadcastToAll();
  });

  socket.on('set_timer', ({ duration }) => {
    gameState.timerDuration = parseInt(duration) || 30;
    broadcastToAll();
  });

  socket.on('start_round', ({ question }) => {
    if (gameState.phase !== 'waiting') return;
    gameState.answers = {};
    gameState.question = question || '';
    Object.values(gameState.players).forEach(p => { p.lastCorrect = false; p.lastPoints = 0; });
    gameState.phase = 'active';
    gameState.timeLeft = gameState.timerDuration;
    if (gameState.timerInterval) clearInterval(gameState.timerInterval);
    gameState.timerInterval = setInterval(() => {
      gameState.timeLeft--;
      if (gameState.timeLeft <= 0) {
        clearInterval(gameState.timerInterval);
        gameState.timerInterval = null;
        gameState.phase = 'results';
      }
      broadcastToAll();
    }, 1000);
    broadcastToAll();
  });

  socket.on('give_points', ({ sessionToken, points }) => {
    if (gameState.players[sessionToken]) {
      const pts = parseFloat(points); 
      gameState.players[sessionToken].score += pts;
      gameState.players[sessionToken].lastPoints = pts;
      gameState.players[sessionToken].lastCorrect = (pts > 0);
      broadcastToAll();
    }
  });

  socket.on('show_leaderboard', () => {
    if (gameState.phase === 'active') return;
    gameState.phase = 'leaderboard';
    broadcastToAll();
  });

  socket.on('new_question', () => {
    if (gameState.phase === 'active') return;
    gameState.phase = 'waiting';
    gameState.answers = {};
    gameState.question = '';
    Object.values(gameState.players).forEach(p => { p.lastCorrect = false; p.lastPoints = 0; });
    broadcastToAll();
  });

  socket.on('kick_player', ({ sessionToken }) => {
    if (gameState.players[sessionToken]) {
      const sid = gameState.players[sessionToken].socketId;
      if (sid) {
        delete socketToSession[sid];
        const targetSocket = io.sockets.sockets.get(sid);
        if (targetSocket) targetSocket.disconnect();
      }
      delete gameState.players[sessionToken];
      delete gameState.answers[sessionToken];
      broadcastToAll();
    }
  });

  socket.on('disconnect', () => {
    const sessionToken = socketToSession[socket.id];
    if (sessionToken) {
      delete socketToSession[socket.id];
      disconnectTimers[sessionToken] = setTimeout(() => {
        if (gameState.players[sessionToken]) {
          gameState.players[sessionToken].isLocked = true;
          gameState.players[sessionToken].rejoinRequest = false;
          broadcastToAll();
        }
        delete disconnectTimers[sessionToken];
      }, 15000);
    }
  });
});

function buildState() {
  const cleanPlayers = {};
  for (const [token, player] of Object.entries(gameState.players)) {
    cleanPlayers[token] = {
      name: player.name,
      score: player.score,
      lastCorrect: player.lastCorrect,
      lastPoints: player.lastPoints,
      isLocked: player.isLocked,
      rejoinRequest: player.rejoinRequest
    };
  }
  return {
    phase: gameState.phase,
    timeLeft: gameState.timeLeft,
    timerDuration: gameState.timerDuration,
    question: gameState.question,
    playerCount: Object.keys(gameState.players).length,
    players: cleanPlayers,
    answers: gameState.answers,
  };
}

function broadcastToAll() { io.emit('state_update', buildState()); }

server.listen(PORT, '0.0.0.0', () => {
  console.log(`✅ Quiz running on http://localhost:${PORT}`);
});
