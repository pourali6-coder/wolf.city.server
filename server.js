const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const cors = require('cors');
const fs = require('fs');
const path = require('path');

const app = express();
const server = http.createServer(app);
app.use(cors());
app.use(express.json({ limit: '1mb' }));
const PORT = process.env.PORT || 3000;
const CAPACITY = 10;
const SERVER_ID = 'wolf-city';
const players = new Map();
const localProfiles = {};
let pool = null;

// Render Postgres is the permanent store. JSON fallback is for local testing only.
if (process.env.DATABASE_URL) {
  const { Pool } = require('pg');
  pool = new Pool({ connectionString: process.env.DATABASE_URL, ssl: { rejectUnauthorized: false } });
}
const PROFILE_FILE = path.join(__dirname, 'profiles.json');
if (!pool) {
  try { Object.assign(localProfiles, JSON.parse(fs.readFileSync(PROFILE_FILE, 'utf8'))); } catch (_) {}
  console.warn('WARNING: DATABASE_URL is missing. Local JSON storage is not persistent on Render.');
}
const cleanAccountId = id => typeof id === 'string' && /^WOLF-[0-9A-F]{10}$/.test(id) ? id : null;
const cleanName = name => String(name || 'Player').replace(/[<>]/g, '').trim().slice(0, 18) || 'Player';
const clamp = (value, min, max) => Math.max(min, Math.min(max, Number(value) || 0));
const allowedJobs = ['chef', 'dealer', 'grocer'];
const cleanJob = job => allowedJobs.includes(job) ? job : null;
const cleanSave = value => {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return {};
  const raw = JSON.stringify(value);
  if (raw.length > 500000) throw new Error('save_too_large');
  return JSON.parse(raw);
};
async function getProfile(id) {
  if (pool) {
    const r = await pool.query('SELECT save_data FROM player_profiles WHERE account_id=$1', [id]);
    return r.rows[0]?.save_data || null;
  }
  return localProfiles[id] || null;
}
async function putProfile(id, data) {
  if (pool) {
    await pool.query(`INSERT INTO player_profiles(account_id, save_data, updated_at)
      VALUES($1,$2::jsonb,NOW()) ON CONFLICT(account_id)
      DO UPDATE SET save_data=EXCLUDED.save_data, updated_at=NOW()`, [id, JSON.stringify(data)]);
  } else {
    localProfiles[id] = data;
    const tmp = PROFILE_FILE + '.tmp';
    fs.writeFileSync(tmp, JSON.stringify(localProfiles));
    fs.renameSync(tmp, PROFILE_FILE);
  }
}

const io = new Server(server, { cors: { origin: '*' }, pingInterval: 25000, pingTimeout: 20000 });
app.get('/', (req, res) => res.send('WOLF CITY SERVER IS ONLINE!'));
app.get('/status', (req, res) => res.json({ name: 'wolf.city', online: true, serverId: SERVER_ID, players: players.size, capacity: CAPACITY, persistentStorage: !!pool }));

io.on('connection', socket => {
  socket.on('joinGame', async data => {
    if (players.has(socket.id)) return;
    if (players.size >= CAPACITY) return socket.emit('joinRejected', { message: 'ظرفیت سرور تکمیل است.' });
    if (data?.serverId && data.serverId !== SERVER_ID) return socket.emit('joinRejected', { message: 'سرور انتخاب‌شده معتبر نیست.' });
    const accountId = cleanAccountId(data?.accountId);
    if (!accountId) return socket.emit('joinRejected', { message: 'شناسه حساب بازیکن معتبر نیست.' });
    try {
      let saveData = await getProfile(accountId);
      if (!saveData) {
        saveData = cleanSave(data?.initialSaveData || {});
        saveData.version = 6;
        saveData.profile = { ...(saveData.profile || {}), accountId, playerName: cleanName(data?.name) };
        saveData.money = clamp(data?.initialBalance, 0, 1000000000);
        await putProfile(accountId, saveData);
      }
      const p = {
        id: socket.id, accountId, serverId: SERVER_ID,
        name: cleanName(data?.name), skin: String(data?.skin || 'wanderer').slice(0, 32),
        x: clamp(data?.x, -155, 330), y: clamp(data?.y, -10, 100), z: clamp(data?.z, -145, 170),
        yaw: clamp(data?.yaw, -1000, 1000), visible: data?.visible !== false, moving: false,
        currentJob: cleanJob(data?.currentJob)
      };
      players.set(socket.id, p);
      socket.emit('joined', { id: socket.id, serverId: SERVER_ID, players: Array.from(players.values()) });
      socket.emit('playerDataLoaded', { data: saveData });
      socket.emit('walletBalance', { balance: Math.max(0, Math.floor(Number(saveData.money) || 0)) });
      socket.broadcast.emit('playerJoined', p);
      broadcastWalletPlayers();
    } catch (e) {
      console.error('join/load error', e);
      socket.emit('joinRejected', { message: 'بارگذاری اطلاعات بازیکن ناموفق بود.' });
    }
  });

  socket.on('savePlayerData', async payload => {
    const p = players.get(socket.id);
    if (!p?.accountId) return;
    try {
      const data = cleanSave(payload?.data);
      data.version = 6;
      data.profile = { ...(data.profile || {}), accountId: p.accountId, playerName: p.name };
      // Preserve the server's current wallet balance if a profile already exists.
      const old = await getProfile(p.accountId);
      if (old && Number.isFinite(Number(old.money))) data.money = Number(old.money);
      await putProfile(p.accountId, data);
      socket.emit('playerDataSaved', { ok: true, updatedAt: Date.now() });
    } catch (e) { socket.emit('playerDataSaved', { ok: false, message: 'ذخیره اطلاعات ناموفق بود.' }); }
  });

  socket.on('walletSync', async value => {
    const p = players.get(socket.id); if (!p?.accountId) return;
    // Legacy compatibility only. Production currency changes should be validated by server-side game actions.
    const balance = Number(value?.balance); if (!Number.isSafeInteger(balance) || balance < 0 || balance > 1000000000) return;
    try { const data = await getProfile(p.accountId) || {}; data.money = balance; await putProfile(p.accountId, data); socket.emit('walletBalance', { balance }); } catch (e) { console.error('wallet save failed', e); }
  });

  socket.on('transferRequest', async request => {
    const sender = players.get(socket.id); if (!sender?.accountId) return;
    const recipientId = cleanAccountId(request?.recipientAccountId), amount = Number(request?.amount);
    const fail = message => socket.emit('transferResult', { ok: false, message });
    if (!recipientId || recipientId === sender.accountId) return fail('گیرنده معتبر نیست.');
    if (!Number.isSafeInteger(amount) || amount <= 0) return fail('مبلغ معتبر نیست.');
    const recipient = Array.from(players.values()).find(p => p.accountId === recipientId);
    if (!recipient) return fail('این بازیکن آنلاین نیست.');
    try {
      const a = await getProfile(sender.accountId) || {}, b = await getProfile(recipientId) || {};
      const balanceA = Math.max(0, Math.floor(Number(a.money) || 0)), balanceB = Math.max(0, Math.floor(Number(b.money) || 0));
      if (amount > balanceA) return fail('موجودی کافی نیست.');
      a.money = balanceA - amount; b.money = balanceB + amount;
      await putProfile(sender.accountId, a); await putProfile(recipientId, b);
      socket.emit('transferResult', { ok: true, amount, recipientName: recipient.name, balance: a.money });
      for (const [id, online] of players) if (online.accountId === recipientId) io.to(id).emit('walletUpdate', { balance: b.money });
    } catch (e) { console.error('transfer failed', e); fail('انتقال انجام نشد. دوباره تلاش کن.'); }
  });

  socket.on('pingCheck', cb => { if (typeof cb === 'function') cb({ serverTime: Date.now() }); });
  socket.on('move', position => {
    const p = players.get(socket.id); if (!p || !position) return;
    p.x = clamp(position.x, -155, 330); p.y = clamp(position.y, -10, 100); p.z = clamp(position.z, -145, 170);
    p.yaw = clamp(position.yaw, -1000, 1000); p.visible = position.visible !== false; p.moving = !!position.moving;
    if ('currentJob' in position) p.currentJob = cleanJob(position.currentJob);
    socket.broadcast.emit('playerMoved', p);
  });
  socket.on('chat', message => {
    const p = players.get(socket.id); if (!p) return;
    const cleanMessage = String(message || '').replace(/[<>]/g, '').trim().slice(0, 200);
    if (cleanMessage) io.emit('chat', { name: p.name, message: cleanMessage });
  });
  socket.on('disconnect', () => { if (players.delete(socket.id)) { io.emit('playerLeft', socket.id); broadcastWalletPlayers(); } });
});
function broadcastWalletPlayers() {
  io.emit('walletPlayers', Array.from(players.values()).filter(p => p.accountId).map(p => ({ accountId: p.accountId, name: p.name })));
}
(async () => {
  if (pool) {
    await pool.query(`CREATE TABLE IF NOT EXISTS player_profiles (
      account_id TEXT PRIMARY KEY,
      save_data JSONB NOT NULL DEFAULT '{}'::jsonb,
      updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )`);
    console.log('Postgres persistence ready');
  }
  server.listen(PORT, '0.0.0.0', () => console.log('WOLF CITY wolf.city server started on port ' + PORT));
})().catch(err => { console.error('Startup failed:', err); process.exit(1); });
