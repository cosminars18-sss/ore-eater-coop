import http from "http";
import { WebSocketServer } from "ws";

const PORT = process.env.PORT || 10000;
const server = http.createServer((req, res) => {
  if (req.url === "/health") {
    res.writeHead(200, { "Content-Type": "text/plain" });
    res.end("ok");
    return;
  }
  res.writeHead(200, { "Content-Type": "text/plain" });
  res.end("Ore Eater relay running");
});

const wss = new WebSocketServer({ server });
const rooms = new Map();

function broadcast(room, senderId, payload) {
  const raw = JSON.stringify(payload);
  for (const [peerId, ws] of room.peers.entries()) {
    if (peerId !== senderId && ws.readyState === 1) {
      ws.send(raw);
    }
  }
}

wss.on("connection", (ws) => {
  const clientId = crypto.randomUUID();
  let currentRoom = null;

  ws.on("message", (data) => {
    let msg;
    try {
      msg = JSON.parse(data.toString());
    } catch {
      return;
    }

    if (msg.type === "join") {
      const code = String(msg.room || "default").slice(0, 24);
      if (!rooms.has(code)) {
        rooms.set(code, { hostId: clientId, peers: new Map() });
      }
      currentRoom = code;
      const room = rooms.get(code);
      room.peers.set(clientId, ws);
      ws.send(JSON.stringify({ type: "joined", id: clientId, hostId: room.hostId }));
      broadcast(room, clientId, { type: "peer_joined", id: clientId });
      return;
    }

    if (!currentRoom) return;
    const room = rooms.get(currentRoom);
    if (!room) return;

    if (msg.type === "world_snapshot" && room.hostId !== clientId) return;
    broadcast(room, clientId, { ...msg, from: clientId });
  });

  ws.on("close", () => {
    if (!currentRoom) return;
    const room = rooms.get(currentRoom);
    if (!room) return;
    room.peers.delete(clientId);
    broadcast(room, clientId, { type: "peer_left", id: clientId });
    if (room.hostId === clientId) {
      const nextHost = room.peers.keys().next().value || null;
      room.hostId = nextHost;
      if (nextHost) {
        broadcast(room, null, { type: "host_changed", hostId: nextHost });
      }
    }
    if (room.peers.size === 0) {
      rooms.delete(currentRoom);
    }
  });
});

server.listen(PORT, () => console.log(`Relay on :${PORT}`));