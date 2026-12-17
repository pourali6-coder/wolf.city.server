
const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const cors = require("cors");
const fs = require("fs");
const path = require("path");

const app = express();
const server = http.createServer(app);

app.use(cors());
app.use(express.json());

const PORT = process.env.PORT || 3000;
const CAPACITY = 10;
const players = new Map();
const WALLET_FILE = path.join(__dirname, "wallets.json");
const wallets = new Map();

try {
  const saved = JSON.parse(fs.readFileSync(WALLET_FILE, "utf8"));
  for (const [id, balance] of Object.entries(saved)) {
    if (/^WOLF-[0-9A-F]{10}$/.test(id) && Number.isSafeInteger(balance) && balance >= 0) {
      wallets.set(id, balance);
    }
  }
} catch (_) {}

const saveWallets = () => {
  const data = Object.fromEntries(wallets);
  const temp = WALLET_FILE + ".tmp";
  fs.writeFileSync(temp, JSON.stringify(data, null, 2), "utf8");
  fs.renameSync(temp, WALLET_FILE);
};

const cleanAccountId = id =>
  typeof id === "string" && /^WOLF-[0-9A-F]{10}$/.test(id) ? id : null;

const broadcastWalletPlayers = () => {
  const online = Array.from(players.values())
    .filter(p => p.accountId)
    .map(p => ({ accountId: p.accountId, name: p.name }));
  io.emit("walletPlayers", online);
};

app.get("/", (req, res) => {
  res.send("WOLF CITY SERVER IS ONLINE!");
});

app.get("/status", (req, res) => {
  res.json({
    name: "WOLF CITY",
    online: true,
    players: players.size,
    capacity: CAPACITY
  });
});

const cleanName = name =>
  String(name || "Player")
    .replace(/[<>]/g, "")
    .trim()
    .slice(0, 18) || "Player";

const clamp = (value, min, max) =>
  Math.max(min, Math.min(max, Number(value) || 0));

const allowedJobs = ["chef", "dealer", "grocer"];

const cleanJob = job =>
  allowedJobs.includes(job) ? job : null;

const io = new Server(server, {
  cors: { origin: "*" }
});

io.on("connection", socket => {
  console.log("Connected:", socket.id);

  socket.on("joinGame", data => {
    if (players.has(socket.id)) return;

    if (players.size >= CAPACITY) {
      socket.emit("joinRejected", {
        message: "Server is full"
      });
      return;
    }

    const accountId = cleanAccountId(data?.accountId);
    if (!accountId) {
      socket.emit("joinRejected", { message: "شناسه حساب بازیکن معتبر نیست" });
      return;
    }

    if (!wallets.has(accountId)) {
      const initial = Number(data?.initialBalance);
      wallets.set(accountId, Number.isSafeInteger(initial) && initial >= 0 ? initial : 0);
      saveWallets();
    }

    const player = {
      id: socket.id,
      accountId,
      name: cleanName(data?.name),
      skin: String(data?.skin || "wanderer").slice(0, 32),
      x: clamp(data?.x, -155, 330),
      y: clamp(data?.y, -10, 100),
      z: clamp(data?.z, -145, 170),
      yaw: clamp(data?.yaw, -1000, 1000),
      visible: data?.visible !== false,
      moving: false,
      currentJob: cleanJob(data?.currentJob)
    };

    players.set(socket.id, player);

    socket.emit("joined", {
      id: socket.id,
      players: Array.from(players.values())
    });

    socket.broadcast.emit("playerJoined", player);
    socket.emit("walletBalance", { balance: wallets.get(accountId) || 0 });
    broadcastWalletPlayers();
  });

  socket.on("walletSync", value => {
    const player = players.get(socket.id);
    if (!player?.accountId) return;

    const balance = Number(value?.balance);
    if (!Number.isSafeInteger(balance) || balance < 0) return;

    wallets.set(player.accountId, balance);
    saveWallets();
    socket.emit("walletBalance", { balance });
  });

  socket.on("transferRequest", request => {
    const sender = players.get(socket.id);
    if (!sender?.accountId) return;

    const recipientId = cleanAccountId(request?.recipientAccountId);
    const amount = Number(request?.amount);
    const fail = message =>
      socket.emit("transferResult", { ok: false, message });

    if (!recipientId || recipientId === sender.accountId)
      return fail("گیرنده معتبر نیست.");

    if (!Number.isSafeInteger(amount) || amount <= 0)
      return fail("مبلغ معتبر نیست.");

    const recipientOnline = Array.from(players.values())
      .find(p => p.accountId === recipientId);

    if (!recipientOnline)
      return fail("این بازیکن دیگر آنلاین نیست.");

    const senderBalance = wallets.get(sender.accountId) || 0;

    if (amount > senderBalance)
      return fail("موجودی کافی نیست.");

    const recipientBalance = wallets.get(recipientId) || 0;

    wallets.set(sender.accountId, senderBalance - amount);
    wallets.set(recipientId, recipientBalance + amount);
    saveWallets();

    socket.emit("transferResult", {
      ok: true,
      amount,
      recipientName: recipientOnline.name,
      balance: wallets.get(sender.accountId)
    });

    for (const [id, onlinePlayer] of players) {
      if (onlinePlayer.accountId === recipientId) {
        io.to(id).emit("walletUpdate", {
          balance: wallets.get(recipientId)
        });
      }
    }
  });

  socket.on("move", position => {
    const player = players.get(socket.id);
    if (!player || !position) return;

    player.x = clamp(position.x, -155, 330);
    player.y = clamp(position.y, -10, 100);
    player.z = clamp(position.z, -145, 170);
    player.yaw = clamp(position.yaw, -1000, 1000);
    player.visible = position.visible !== false;
    player.moving = !!position.moving;

    if ("currentJob" in position) {
      player.currentJob = cleanJob(position.currentJob);
    }

    socket.broadcast.emit("playerMoved", player);
  });

  socket.on("chat", message => {
    const player = players.get(socket.id);
    if (!player) return;

    const cleanMessage = String(message || "")
      .replace(/[<>]/g, "")
      .trim()
      .slice(0, 200);

    if (cleanMessage) {
      io.emit("chat", {
        name: player.name,
        message: cleanMessage
      });
    }
  });

  socket.on("disconnect", () => {
    if (players.delete(socket.id)) {
      io.emit("playerLeft", socket.id);
      broadcastWalletPlayers();
      console.log("Disconnected:", socket.id);
    }
  });
});

server.listen(PORT, "0.0.0.0", () => {
  console.log("WOLF CITY SERVER STARTED!");
  console.log("http://localhost:" + PORT);
});
