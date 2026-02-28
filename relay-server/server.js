const { WebSocketServer } = require("ws");

const PORT = parseInt(process.env.PORT || "8080", 10);
const CODE_LENGTH = 6;
const CODE_CHARS = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"; // no 0/O/1/I ambiguity

// Room = { code, peers: Map<peerId, ws>, nextId: int }
const rooms = new Map();

function generateCode() {
  let code;
  do {
    code = "";
    for (let i = 0; i < CODE_LENGTH; i++)
      code += CODE_CHARS[Math.floor(Math.random() * CODE_CHARS.length)];
  } while (rooms.has(code));
  return code;
}

function sendJSON(ws, obj) {
  if (ws.readyState === 1) ws.send(JSON.stringify(obj));
}

function sendBinary(ws, buf) {
  if (ws.readyState === 1) ws.send(buf);
}

function removeFromRoom(ws) {
  const room = ws._room;
  if (!room) return;
  const id = ws._peerId;
  room.peers.delete(id);
  ws._room = null;
  console.log(`[Room ${room.code}] Peer ${id} left (${room.peers.size} remaining)`);
  // Notify remaining peers
  for (const [pid, peer] of room.peers) {
    sendJSON(peer, { type: "peer_disconnected", id });
  }
  // Clean up empty rooms
  if (room.peers.size === 0) {
    rooms.delete(room.code);
    console.log(`[Room ${room.code}] Deleted (empty)`);
  }
}

const wss = new WebSocketServer({ port: PORT });
console.log(`Relay server listening on port ${PORT}`);

wss.on("connection", (ws) => {
  ws._room = null;
  ws._peerId = 0;

  ws.on("message", (data, isBinary) => {
    if (isBinary) {
      // Binary frame: relay multiplayer packet
      // Format: [target (4 bytes LE)] [payload...]
      const room = ws._room;
      if (!room || data.length < 4) return;
      const buf = Buffer.from(data);
      const target = buf.readInt32LE(0);
      const payload = buf.slice(4);

      // Build forwarded frame: [from (4 bytes LE)] [payload...]
      const fwd = Buffer.alloc(4 + payload.length);
      fwd.writeInt32LE(ws._peerId, 0);
      payload.copy(fwd, 4);

      if (target === 0) {
        // Broadcast to all except sender
        for (const [pid, peer] of room.peers) {
          if (pid !== ws._peerId) sendBinary(peer, fwd);
        }
      } else {
        // Send to specific peer
        const peer = room.peers.get(target);
        if (peer) sendBinary(peer, fwd);
      }
      return;
    }

    // Text frame: control message (JSON)
    let msg;
    try {
      msg = JSON.parse(data.toString());
    } catch {
      return sendJSON(ws, { type: "error", msg: "Invalid JSON" });
    }

    if (msg.type === "create") {
      if (ws._room) removeFromRoom(ws);
      const code = generateCode();
      const room = { code, peers: new Map(), nextId: 2 };
      ws._peerId = 1; // Host is always peer 1
      ws._room = room;
      room.peers.set(1, ws);
      rooms.set(code, room);
      console.log(`[Room ${code}] Created by host`);
      sendJSON(ws, { type: "created", code, id: 1 });
    } else if (msg.type === "join") {
      if (ws._room) removeFromRoom(ws);
      const code = (msg.code || "").toUpperCase().trim();
      const room = rooms.get(code);
      if (!room) {
        return sendJSON(ws, { type: "error", msg: "Room not found" });
      }
      const id = room.nextId++;
      ws._peerId = id;
      ws._room = room;

      // Notify existing peers about the new peer
      for (const [pid, peer] of room.peers) {
        sendJSON(peer, { type: "peer_connected", id });
      }

      room.peers.set(id, ws);
      console.log(`[Room ${code}] Peer ${id} joined (${room.peers.size} in room)`);

      // Tell the new peer their ID and existing peer list
      const existingIds = [];
      for (const pid of room.peers.keys()) {
        if (pid !== id) existingIds.push(pid);
      }
      sendJSON(ws, { type: "joined", id, peers: existingIds });
    } else if (msg.type === "ping") {
      sendJSON(ws, { type: "pong" });
    }
  });

  ws.on("close", () => {
    removeFromRoom(ws);
  });

  ws.on("error", () => {
    removeFromRoom(ws);
  });
});
