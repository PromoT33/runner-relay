const http = require("http");
const fs = require("fs");
const path = require("path");
const WebSocket = require("ws");

const PORT = process.env.PORT || 8080;

const server = http.createServer((req, res) => {
  if (req.url === "/viewer" || req.url === "/viewer.html") {
    const viewerPath = path.join(__dirname, "viewer.html");
    if (fs.existsSync(viewerPath)) {
      res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
      fs.createReadStream(viewerPath).pipe(res);
      return;
    }
  }
  res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
  res.end("RunNeR WebSocket relay is running.");
});

const wss = new WebSocket.Server({ server });

// rooms: Map<roomName, Set<WebSocket>>
const rooms = new Map();

function normalizeRoom(roomName) {
  if (typeof roomName !== "string") return null;
  const cleaned = roomName.trim();
  return cleaned.length > 0 ? cleaned : null;
}

function joinRoom(ws, roomName) {
  const room = normalizeRoom(roomName);
  if (!room) return null;

  if (ws.room && rooms.has(ws.room)) {
    rooms.get(ws.room).delete(ws);
    if (rooms.get(ws.room).size === 0) {
      rooms.delete(ws.room);
    }
  }
  ws.room = room;
  if (!rooms.has(room)) {
    rooms.set(room, new Set());
  }
  rooms.get(room).add(ws);
  return room;
}

function leaveRoom(ws) {
  if (ws.room && rooms.has(ws.room)) {
    rooms.get(ws.room).delete(ws);
    if (rooms.get(ws.room).size === 0) {
      rooms.delete(ws.room);
    }
  }
  ws.room = null;
}

function broadcastToRoom(sender, roomName, data, isBinary) {
  const room = normalizeRoom(roomName) || sender.room;
  if (!room) return;
  const peers = rooms.get(room);
  if (!peers) return;

  for (const client of peers) {
    if (client !== sender && client.readyState === WebSocket.OPEN) {
      client.send(data, { binary: isBinary });
    }
  }
}

wss.on("connection", (ws) => {
  ws.room = null;
  ws.role = "unknown";
  ws.isAlive = true;

  ws.on("pong", () => {
    ws.isAlive = true;
  });

  ws.on("message", (raw, isBinary) => {
    if (isBinary) {
      if (ws.room) {
        broadcastToRoom(ws, ws.room, raw, true);
      }
      return;
    }

    const text = raw.toString("utf8");
    let msg = null;
    try {
      msg = JSON.parse(text);
    } catch (_) {
      if (ws.room) {
        broadcastToRoom(ws, ws.room, text, false);
      }
      return;
    }

    if (msg && msg.type === "register") {
      ws.role = msg.role || ws.role;
      const joined = joinRoom(ws, msg.room || ws.room);
      if (joined) {
        ws.send(JSON.stringify({ type: "registered", room: joined, role: ws.role }));
      }
      return;
    }

    const msgRoom = normalizeRoom(msg && msg.room);
    if (msgRoom && msgRoom !== ws.room) {
      joinRoom(ws, msgRoom);
    }

    const targetRoom = msgRoom || ws.room;
    if (targetRoom) {
      broadcastToRoom(ws, targetRoom, text, false);
    }
  });

  ws.on("close", () => {
    leaveRoom(ws);
  });

  ws.on("error", () => {
    leaveRoom(ws);
  });
});

const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) {
      leaveRoom(ws);
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }
}, 25000);

wss.on("close", () => {
  clearInterval(heartbeat);
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`RunNeR relay listening on port ${PORT}`);
});
