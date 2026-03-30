// ================================================================
//  KHAI RAMBO CASHFLOW GAME — Multiplayer WebSocket Server
// ================================================================
const express = require('express');
const http = require('http');
const { WebSocketServer } = require('ws');
const path = require('path');
const crypto = require('crypto');

const app = express();
const server = http.createServer(app);
const wss = new WebSocketServer({ server });

// Serve static files from parent directory
app.use(express.static(path.join(__dirname, '..')));

// ── Game Rooms ─────────────────────────────────────────────────
const rooms = new Map(); // roomCode -> Room

function generateRoomCode() {
  let code;
  do {
    code = String(Math.floor(100000 + Math.random() * 900000));
  } while (rooms.has(code));
  return code;
}

function createRoom(hostWs, hostName) {
  const code = generateRoomCode();
  const playerId = crypto.randomBytes(4).toString('hex');
  const room = {
    code,
    phase: 'lobby', // lobby | character-select | playing | game-over
    players: new Map(), // playerId -> { ws, name, characterId, ready, playerState }
    turnOrder: [],       // array of playerIds in turn order
    currentTurnIdx: 0,
    turnNumber: 1,
    hostId: playerId,
    maxPlayers: 4,
  };
  room.players.set(playerId, {
    ws: hostWs,
    name: hostName,
    characterId: null,
    ready: false,
    playerState: null,
  });
  rooms.set(code, room);
  hostWs._playerId = playerId;
  hostWs._roomCode = code;
  return { code, playerId };
}

function joinRoom(code, ws, playerName) {
  const room = rooms.get(code);
  if (!room) return { error: 'Room not found. Check your code.' };
  if (room.phase !== 'lobby') return { error: 'Game already started.' };
  if (room.players.size >= room.maxPlayers) return { error: 'Room is full (max 4 players).' };
  const playerId = crypto.randomBytes(4).toString('hex');
  room.players.set(playerId, {
    ws,
    name: playerName,
    characterId: null,
    ready: false,
    playerState: null,
  });
  ws._playerId = playerId;
  ws._roomCode = code;
  return { playerId };
}

function broadcastRoom(room, msg) {
  const data = JSON.stringify(msg);
  for (const [, p] of room.players) {
    if (p.ws && p.ws.readyState === 1) p.ws.send(data);
  }
}

function sendTo(ws, msg) {
  if (ws && ws.readyState === 1) ws.send(JSON.stringify(msg));
}

function getLobbyState(room) {
  const players = [];
  for (const [id, p] of room.players) {
    players.push({ id, name: p.name, characterId: p.characterId, ready: p.ready, isHost: id === room.hostId });
  }
  return {
    type: 'lobby-state',
    code: room.code,
    phase: room.phase,
    players,
    hostId: room.hostId,
  };
}

function getGameState(room) {
  const players = [];
  for (const id of room.turnOrder) {
    const p = room.players.get(id);
    if (p && p.playerState) {
      players.push({ id, name: p.name, ...p.playerState });
    }
  }
  return {
    type: 'game-state',
    phase: room.phase,
    players,
    currentTurnId: room.turnOrder[room.currentTurnIdx],
    turnNumber: room.turnNumber,
  };
}

function removePlayer(ws) {
  const code = ws._roomCode;
  const playerId = ws._playerId;
  if (!code || !playerId) return;
  const room = rooms.get(code);
  if (!room) return;
  room.players.delete(playerId);
  // Remove from turn order
  const tIdx = room.turnOrder.indexOf(playerId);
  if (tIdx >= 0) {
    room.turnOrder.splice(tIdx, 1);
    if (room.currentTurnIdx >= room.turnOrder.length) room.currentTurnIdx = 0;
  }
  if (room.players.size === 0) {
    rooms.delete(code);
    return;
  }
  // Transfer host
  if (playerId === room.hostId) {
    room.hostId = room.players.keys().next().value;
  }
  if (room.phase === 'lobby' || room.phase === 'character-select') {
    broadcastRoom(room, getLobbyState(room));
  } else {
    broadcastRoom(room, { type: 'player-left', playerId, name: ws._playerName || 'Player' });
    broadcastRoom(room, getGameState(room));
  }
}

// ── WebSocket Handling ─────────────────────────────────────────
wss.on('connection', (ws) => {
  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }

    switch (msg.type) {
      case 'create-room': {
        const name = String(msg.name || 'Player').slice(0, 20);
        const { code, playerId } = createRoom(ws, name);
        ws._playerName = name;
        sendTo(ws, { type: 'room-created', code, playerId });
        const room = rooms.get(code);
        broadcastRoom(room, getLobbyState(room));
        break;
      }

      case 'join-room': {
        const name = String(msg.name || 'Player').slice(0, 20);
        const code = String(msg.code || '').trim();
        const result = joinRoom(code, ws, name);
        if (result.error) {
          sendTo(ws, { type: 'error', message: result.error });
          return;
        }
        ws._playerName = name;
        sendTo(ws, { type: 'room-joined', code, playerId: result.playerId });
        const room = rooms.get(code);
        broadcastRoom(room, getLobbyState(room));
        break;
      }

      case 'select-character': {
        const room = rooms.get(ws._roomCode);
        if (!room) return;
        const player = room.players.get(ws._playerId);
        if (!player) return;
        // Check character not taken by another player (custom chars are always allowed)
        const charId = msg.characterId;
        if (charId !== 'custom') {
          for (const [id, p] of room.players) {
            if (id !== ws._playerId && p.characterId === charId) {
              sendTo(ws, { type: 'error', message: 'Character already taken!' });
              return;
            }
          }
        }
        player.characterId = charId;
        player.ready = !!charId;
        broadcastRoom(room, getLobbyState(room));
        break;
      }

      case 'start-game': {
        const room = rooms.get(ws._roomCode);
        if (!room || ws._playerId !== room.hostId) return;
        // Check all players have selected a character
        const allReady = [...room.players.values()].every(p => p.ready && p.characterId);
        if (!allReady || room.players.size < 2) {
          sendTo(ws, { type: 'error', message: room.players.size < 2 ? 'Need at least 2 players!' : 'All players must select a character!' });
          return;
        }
        room.phase = 'playing';
        room.turnOrder = [...room.players.keys()];
        room.currentTurnIdx = 0;
        room.turnNumber = 1;
        // Signal clients to initialize their own player state
        broadcastRoom(room, { type: 'game-start', turnOrder: room.turnOrder });
        break;
      }

      case 'player-state-init': {
        // Client sends its initialized player state after character selection
        const room = rooms.get(ws._roomCode);
        if (!room) return;
        const player = room.players.get(ws._playerId);
        if (!player) return;
        player.playerState = msg.playerState;
        // Check if all players have sent their state
        const allInit = room.turnOrder.every(id => room.players.get(id)?.playerState);
        if (allInit) {
          broadcastRoom(room, getGameState(room));
        }
        break;
      }

      case 'turn-action': {
        // Player performed an action (roll, buy, sell, etc.) — they send updated state
        const room = rooms.get(ws._roomCode);
        if (!room || room.phase !== 'playing') return;
        const currentId = room.turnOrder[room.currentTurnIdx];
        if (ws._playerId !== currentId) {
          sendTo(ws, { type: 'error', message: "It's not your turn!" });
          return;
        }
        const player = room.players.get(ws._playerId);
        if (!player) return;
        player.playerState = msg.playerState;
        // Broadcast updated game state to all
        broadcastRoom(room, getGameState(room));
        break;
      }

      case 'end-turn': {
        const room = rooms.get(ws._roomCode);
        if (!room || room.phase !== 'playing') return;
        if (ws._playerId !== room.turnOrder[room.currentTurnIdx]) return;
        // Check if this player won
        if (msg.won) {
          room.phase = 'game-over';
          broadcastRoom(room, { type: 'game-over', winnerId: ws._playerId, winnerName: ws._playerName });
          broadcastRoom(room, getGameState(room));
          return;
        }
        // Advance to next player
        room.currentTurnIdx = (room.currentTurnIdx + 1) % room.turnOrder.length;
        if (room.currentTurnIdx === 0) room.turnNumber++;
        broadcastRoom(room, getGameState(room));
        break;
      }

      case 'reset-game': {
        const room = rooms.get(ws._roomCode);
        if (!room || ws._playerId !== room.hostId) return;
        room.phase = 'lobby';
        room.turnOrder = [];
        room.currentTurnIdx = 0;
        room.turnNumber = 1;
        for (const [, p] of room.players) {
          p.characterId = null;
          p.ready = false;
          p.playerState = null;
        }
        broadcastRoom(room, { type: 'game-reset' });
        broadcastRoom(room, getLobbyState(room));
        break;
      }

      case 'ping': {
        sendTo(ws, { type: 'pong' });
        break;
      }
    }
  });

  ws.on('close', () => removePlayer(ws));
  ws.on('error', () => removePlayer(ws));
});

// ── Cleanup stale rooms every 5 minutes ────────────────────────
setInterval(() => {
  for (const [code, room] of rooms) {
    const alive = [...room.players.values()].some(p => p.ws && p.ws.readyState === 1);
    if (!alive) rooms.delete(code);
  }
}, 5 * 60 * 1000);

// ── Start ──────────────────────────────────────────────────────
const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`🎲 Khai Rambo Cashflow Game Server`);
  console.log(`   HTTP:  http://localhost:${PORT}`);
  console.log(`   WS:    ws://localhost:${PORT}`);
  console.log(`   Ready for multiplayer! 🚀`);
});
