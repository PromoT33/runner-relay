const http = require("http");
const WebSocket = require("ws");

const PORT = process.env.PORT || 8080;

const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain" });
  res.end("RunNeR relay running");
});

const wss = new WebSocket.Server({ server });
const rooms = new Map();

function joinRoom(ws, roomName) {
  const room = (roomName || "room1").trim() || "room1";
  if (ws.room && rooms.has(ws.room)) {
    rooms.get(ws.room).delete(ws);
    if (rooms.get(ws.room).size === 0) rooms.delete(ws.room);
  }
  ws.room = room;
  if (!rooms.has(room)) rooms.set(room, new Set());
  rooms.get(room).add(ws);
}

wss.on("connection", (ws) => {
  joinRoom(ws, "room1");

  ws.on("message", (raw, isBinary) => {
    if (!isBinary) {
      try {
        const msg = JSON.parse(raw.toString("utf8"));
        if (msg.type === "register") {
          joinRoom(ws, msg.room || ws.room);
          return;
        }
      } catch (_) {}
    }

    const peers = rooms.get(ws.room);
    if (!peers) return;
    for (const client of peers) {
      if (client !== ws && client.readyState === WebSocket.OPEN) {
        client.send(raw, { binary: isBinary });
      }
    }
  });

  ws.on("close", () => {
    if (ws.room && rooms.has(ws.room)) {
      rooms.get(ws.room).delete(ws);
      if (rooms.get(ws.room).size === 0) rooms.delete(ws.room);
    }
  });
});

server.listen(PORT, "0.0.0.0", () => {
  console.log("Listening on port " + PORT);
});
