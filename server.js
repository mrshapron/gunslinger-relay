const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 10000;

// Room storage: Map<roomCode, { host: ws, client: ws, createdAt: number }>
const rooms = new Map();

// HTTP server with health endpoint
const httpServer = http.createServer((req, res) => {
  if (req.url === '/' || req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ status: 'ok', rooms: rooms.size }));
  } else {
    res.writeHead(404);
    res.end();
  }
});

const wss = new WebSocketServer({ server: httpServer });

wss.on('connection', (ws) => {
  ws._room = null;
  ws._role = null;

  ws.on('message', (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw);
    } catch (e) {
      return;
    }

    if (msg.type === 'ping') {
      ws.send(JSON.stringify({ type: 'pong' }));
      return;
    }

    if (msg.type === 'create') {
      const code = msg.room;
      if (!code) {
        ws.send(JSON.stringify({ type: 'error', message: 'Missing room code' }));
        return;
      }
      if (rooms.has(code)) {
        ws.send(JSON.stringify({ type: 'error', message: 'Room already exists' }));
        return;
      }
      rooms.set(code, { host: ws, client: null, createdAt: Date.now() });
      ws._room = code;
      ws._role = 'host';
      ws.send(JSON.stringify({ type: 'created', room: code }));
      console.log(`Room ${code} created (${rooms.size} active)`);
      return;
    }

    if (msg.type === 'join') {
      const code = msg.room;
      if (!code || !rooms.has(code)) {
        ws.send(JSON.stringify({ type: 'error', message: 'Room not found' }));
        return;
      }
      const room = rooms.get(code);
      if (room.client) {
        ws.send(JSON.stringify({ type: 'error', message: 'Room is full' }));
        return;
      }
      room.client = ws;
      ws._room = code;
      ws._role = 'client';
      ws.send(JSON.stringify({ type: 'joined', room: code }));
      if (room.host && room.host.readyState === 1) {
        room.host.send(JSON.stringify({ type: 'peer_joined' }));
      }
      console.log(`Room ${code} joined`);
      return;
    }

    if (msg.type === 'relay') {
      const code = ws._room;
      if (!code || !rooms.has(code)) return;
      const room = rooms.get(code);
      const peer = ws._role === 'host' ? room.client : room.host;
      if (peer && peer.readyState === 1) {
        peer.send(JSON.stringify({ type: 'relayed', data: msg.data }));
      }
      return;
    }
  });

  ws.on('close', () => {
    const code = ws._room;
    if (!code || !rooms.has(code)) return;
    const room = rooms.get(code);

    // Notify the remaining peer
    const peer = ws._role === 'host' ? room.client : room.host;
    if (peer && peer.readyState === 1) {
      peer.send(JSON.stringify({ type: 'peer_disconnected' }));
    }

    // Clean up the room
    rooms.delete(code);
    console.log(`Room ${code} closed (${rooms.size} active)`);
  });
});

// Stale room cleanup every 5 minutes
setInterval(() => {
  const now = Date.now();
  for (const [code, room] of rooms) {
    // Remove rooms older than 30 min with no client
    if (!room.client && now - room.createdAt > 30 * 60 * 1000) {
      if (room.host && room.host.readyState === 1) {
        room.host.send(JSON.stringify({ type: 'error', message: 'Room expired' }));
        room.host.close();
      }
      rooms.delete(code);
      console.log(`Room ${code} expired (stale)`);
    }
  }
}, 5 * 60 * 1000);

httpServer.listen(PORT, () => {
  console.log(`Gunslinger relay server running on port ${PORT}`);
});
