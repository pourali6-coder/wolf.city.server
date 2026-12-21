
'use strict';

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

const PORT = Number(process.env.PORT) || 3000;
const CAPACITY = 10;
const SERVER_ID = 'wolf-city';
const MAX_MONEY = 1000000000;
const HOUSE_LOT_COUNT = 6;

const YALDA_GIFT_CODE = 'یلدا مبارک';
const YALDA_GIFT_AMOUNT = 2000;

const PROFILE_FILE = path.join(__dirname, 'profiles.json');
const WORLD_FILE = path.join(__dirname, 'world-state.json');

const players = new Map();
const accountSockets = new Map();
const localProfiles = {};
const localHouseLots = new Map();
const localGiftRedemptions = new Set();

let pool = null;
let databaseReady = false;

// PostgreSQL
if (process.env.DATABASE_URL) {
  const { Pool } = require('pg');

  pool = new Pool({
    connectionString: process.env.DATABASE_URL,
    ssl: { rejectUnauthorized: false },
    max: 8,
    idleTimeoutMillis: 30000,
    connectionTimeoutMillis: 8000
  });
}

function readJson(file, fallback) {
  try {
    const parsed = JSON.parse(fs.readFileSync(file, 'utf8'));
    return parsed && typeof parsed === 'object'
      ? parsed
      : fallback;
  } catch (_) {
    return fallback;
  }
}

function writeJsonAtomic(file, data) {
  const temp = file + '.tmp';

  fs.writeFileSync(
    temp,
    JSON.stringify(data),
    'utf8'
  );

  fs.renameSync(temp, file);
}

// Load existing local profiles
const loadedProfiles = readJson(PROFILE_FILE, {});

if (!Array.isArray(loadedProfiles)) {
  Object.assign(localProfiles, loadedProfiles);
}

// Load existing local world state
const loadedWorld = readJson(WORLD_FILE, {});

if (
  loadedWorld.houses &&
  typeof loadedWorld.houses === 'object'
) {
  for (const [key, value] of Object.entries(loadedWorld.houses)) {
    const lotId = Number(key);

    if (
      Number.isInteger(lotId) &&
      lotId >= 0 &&
      lotId < HOUSE_LOT_COUNT
    ) {
      localHouseLots.set(lotId, value);
    }
  }
}

if (Array.isArray(loadedWorld.giftRedemptions)) {
  for (const item of loadedWorld.giftRedemptions) {
    if (typeof item === 'string') {
      localGiftRedemptions.add(item);
    }
  }
}

// Queues to prevent overlapping file writes
let localQueue = Promise.resolve();

function withLocalQueue(task) {
  const current = localQueue.then(task, task);
  localQueue = current.catch(() => {});
  return current;
}

// Per-account queue
const accountQueues = new Map();

function withAccountQueue(accountId, task) {
  const previous =
    accountQueues.get(accountId) || Promise.resolve();

  const current = previous.then(task, task);
  const settled = current.catch(() => {});

  accountQueues.set(accountId, settled);

  settled.finally(() => {
    if (accountQueues.get(accountId) === settled) {
      accountQueues.delete(accountId);
    }
  });

  return current;
}

function persistLocalProfiles() {
  writeJsonAtomic(PROFILE_FILE, localProfiles);
}

function persistLocalWorld() {
  const houses = {};

  for (const [id, house] of localHouseLots.entries()) {
    houses[String(id)] = house;
  }

  writeJsonAtomic(WORLD_FILE, {
    houses,
    giftRedemptions: Array.from(localGiftRedemptions)
  });
}

// Validation helpers
function cleanAccountId(id) {
  return (
    typeof id === 'string' &&
    /^WOLF-[0-9A-F]{10}$/.test(id)
  ) ? id : null;
}

function cleanName(name) {
  return String(name || 'Player')
    .replace(/[<>]/g, '')
    .trim()
    .slice(0, 18) || 'Player';
}

function cleanJob(job) {
  return ['chef', 'dealer', 'grocer'].includes(job)
    ? job
    : null;
}

function clamp(value, min, max) {
  const number = Number(value);

  return Math.max(
    min,
    Math.min(max, Number.isFinite(number) ? number : 0)
  );
}

function cleanMoney(value, fallback = 0) {
  const amount = Number(value);

  if (!Number.isSafeInteger(amount) || amount < 0) {
    return fallback;
  }

  return Math.min(amount, MAX_MONEY);
}

function cleanSave(value) {
  if (
    !value ||
    typeof value !== 'object' ||
    Array.isArray(value)
  ) {
    return {};
  }

  const raw = JSON.stringify(value);

  if (Buffer.byteLength(raw, 'utf8') > 500000) {
    throw new Error('save_too_large');
  }

  return JSON.parse(raw);
}

// House prices must match the HTML game
const HOUSE_TYPES = Object.freeze({
  cottage: 1500,
  modern: 2600,
  villa: 4200,
  luxury: 6500
});

const HOUSE_FURNITURE = Object.freeze({
  sofa: 250,
  bed: 300,
  table: 180,
  tv: 450,
  plant: 100,
  rug: 220
});

// Profile storage
async function getProfile(accountId) {
  if (databaseReady && pool) {
    const result = await pool.query(
      'SELECT save_data FROM player_profiles WHERE account_id = $1',
      [accountId]
    );

    return result.rows[0]?.save_data || null;
  }

  return localProfiles[accountId] || null;
}

async function putProfile(accountId, data) {
  if (databaseReady && pool) {
    await pool.query(
      `INSERT INTO player_profiles(
         account_id, save_data, updated_at
       )
       VALUES($1, $2::jsonb, NOW())
       ON CONFLICT(account_id)
       DO UPDATE SET
         save_data = EXCLUDED.save_data,
         updated_at = NOW()`,
      [accountId, JSON.stringify(data)]
    );

    return;
  }

  await withLocalQueue(() => {
    localProfiles[accountId] = data;
    persistLocalProfiles();
  });
}

// Get all six house lots
async function listHouseLots() {
  if (databaseReady && pool) {
    const result = await pool.query(
      `SELECT lot_id, owner_account_id, owner_name,
              house_type, house_data
       FROM city_houses
       WHERE lot_id >= 0 AND lot_id < $1
       ORDER BY lot_id`,
      [HOUSE_LOT_COUNT]
    );

    const byId = new Map(
      result.rows.map(row => [Number(row.lot_id), row])
    );

    return Array.from(
      { length: HOUSE_LOT_COUNT },
      (_, id) => {
        const row = byId.get(id);

        return row
          ? {
              lotId: Number(row.lot_id),
              ownerAccountId: row.owner_account_id,
              ownerName: row.owner_name,
              houseType: row.house_type,
              houseData: row.house_data || {
                furniture: []
              }
            }
          : {
              lotId: id,
              ownerAccountId: null,
              ownerName: null,
              houseType: null,
              houseData: { furniture: [] }
            };
      }
    );
  }

  return Array.from(
    { length: HOUSE_LOT_COUNT },
    (_, id) =>
      localHouseLots.get(id) || {
        lotId: id,
        ownerAccountId: null,
        ownerName: null,
        houseType: null,
        houseData: { furniture: [] }
      }
  );
}

// Broadcast online players
function broadcastWalletPlayers(io) {
  io.emit(
    'walletPlayers',
    Array.from(players.values())
      .filter(player => player.accountId)
      .map(player => ({
        accountId: player.accountId,
        name: player.name
      }))
  );
}

// Database initialization
async function initializeDatabase() {
  if (!pool) return false;

  try {
    await pool.query('SELECT 1');

    await pool.query(`
      CREATE TABLE IF NOT EXISTS player_profiles (
        account_id TEXT PRIMARY KEY,
        save_data JSONB NOT NULL DEFAULT '{}'::jsonb,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )
    `);

    await pool.query(`
      CREATE TABLE IF NOT EXISTS city_houses (
        lot_id INTEGER PRIMARY KEY,
        owner_account_id TEXT NOT NULL,
        owner_name TEXT NOT NULL,
        house_type TEXT NOT NULL,
        house_data JSONB NOT NULL
          DEFAULT '{"furniture":[]}'::jsonb,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )
    `);

    await pool.query(`
      CREATE TABLE IF NOT EXISTS gift_redemptions (
        account_id TEXT NOT NULL,
        code TEXT NOT NULL,
        amount INTEGER NOT NULL,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        PRIMARY KEY (account_id, code)
      )
    `);

    databaseReady = true;

    console.log(
      'PostgreSQL persistence ready. Existing records were preserved.'
    );

    return true;

  } catch (error) {
    databaseReady = false;

    console.error(
      'PostgreSQL unavailable; using local JSON:',
      error.message
    );

    try {
      await pool.end();
    } catch (_) {}

    pool = null;

    return false;
  }
}

// Socket.IO
const io = new Server(server, {
  cors: { origin: '*' },
  pingInterval: 25000,
  pingTimeout: 20000,
  maxHttpBufferSize: 1e6
});

app.get('/', (_req, res) => {
  res.send('WOLF CITY SERVER IS ONLINE!');
});

// Server status
app.get('/status', (_req, res) => {
  res.json({
    name: 'wolf.city',
    online: true,
    serverId: SERVER_ID,
    players: players.size,
    capacity: CAPACITY,
    persistentStorage: databaseReady,
    storageMode: databaseReady
      ? 'postgresql'
      : 'local-json'
  });
});

io.on('connection', socket => {

  // Player login
  socket.on('joinGame', async data => {
    if (players.has(socket.id)) return;

    if (players.size >= CAPACITY) {
      socket.emit('joinRejected', {
        message: 'ظرفیت سرور تکمیل است.'
      });
      return;
    }

    if (
      data?.serverId &&
      data.serverId !== SERVER_ID
    ) {
      socket.emit('joinRejected', {
        message: 'سرور انتخاب‌شده معتبر نیست.'
      });
      return;
    }

    const accountId = cleanAccountId(data?.accountId);

    if (!accountId) {
      socket.emit('joinRejected', {
        message: 'شناسه حساب بازیکن معتبر نیست.'
      });
      return;
    }

    if (accountSockets.has(accountId)) {
      socket.emit('joinRejected', {
        message: 'این حساب از دستگاه دیگری وارد بازی شده است.'
      });
      return;
    }

    try {
      const initialData = cleanSave(
        data?.initialSaveData || {}
      );

      initialData.version = 6;

      initialData.profile = {
        ...(initialData.profile || {}),
        accountId,
        playerName: cleanName(data?.name)
      };

      initialData.money = cleanMoney(
        data?.initialBalance,
        cleanMoney(initialData.money, 1000)
      );

      let saveData = await getProfile(accountId);

      if (!saveData) {
        saveData = initialData;
        await putProfile(accountId, saveData);
      }

      const player = {
        id: socket.id,
        accountId,
        serverId: SERVER_ID,
        name: cleanName(data?.name),

        skin: String(data?.skin || 'wanderer')
          .replace(/[<>]/g, '')
          .slice(0, 32),

        x: clamp(data?.x, -280, 330),
        y: clamp(data?.y, -10, 100),
        z: clamp(data?.z, -145, 170),
        yaw: clamp(data?.yaw, -1000, 1000),

        visible: data?.visible !== false,
        moving: false,
        currentJob: cleanJob(data?.currentJob)
      };

      players.set(socket.id, player);
      accountSockets.set(accountId, socket.id);

      socket.emit('joined', {
        id: socket.id,
        serverId: SERVER_ID,
        players: Array.from(players.values())
      });

      socket.emit('playerDataLoaded', {
        data: saveData
      });

      socket.emit('walletBalance', {
        balance: cleanMoney(saveData.money, 0)
      });

      socket.broadcast.emit('playerJoined', player);

      broadcastWalletPlayers(io);

    } catch (error) {
      console.error('join/load error:', error);

      socket.emit('joinRejected', {
        message: 'بارگذاری اطلاعات بازیکن ناموفق بود.'
      });
    }
  });

  // Save player profile
  socket.on('savePlayerData', async payload => {
    const player = players.get(socket.id);
    if (!player?.accountId) return;

    try {
      const data = cleanSave(payload?.data);

      data.version = 6;

      data.profile = {
        ...(data.profile || {}),
        accountId: player.accountId,
        playerName: player.name
      };

      await withAccountQueue(player.accountId, async () => {
        const old = await getProfile(player.accountId) || {};

        // Preserve the balance already stored by the server.
        if (old.money !== undefined) {
          data.money = cleanMoney(old.money, 0);
        }

        await putProfile(player.accountId, data);
      });

      socket.emit('playerDataSaved', {
        ok: true,
        updatedAt: Date.now()
      });

    } catch (error) {
      console.error('savePlayerData failed:', error);

      socket.emit('playerDataSaved', {
        ok: false,
        message: 'ذخیره اطلاعات ناموفق بود.'
      });
    }
  });

  // Legacy wallet sync for current HTML compatibility.
  // This event still trusts the client's balance; see note after the code.
  socket.on('walletSync', async value => {
    const player = players.get(socket.id);
    if (!player?.accountId) return;

    const balance = Number(value?.balance);

    if (
      !Number.isSafeInteger(balance) ||
      balance < 0 ||
      balance > MAX_MONEY
    ) {
      return;
    }

    try {
      await withAccountQueue(player.accountId, async () => {
        const data = await getProfile(player.accountId) || {};
        data.money = balance;
        await putProfile(player.accountId, data);
      });

      socket.emit('walletBalance', { balance });

    } catch (error) {
      console.error('wallet save failed:', error);
    }
  });

  // Transfer money
  socket.on('transferRequest', async request => {
    const sender = players.get(socket.id);
    if (!sender?.accountId) return;

    const recipientId = cleanAccountId(
      request?.recipientAccountId
    );

    const amount = Number(request?.amount);

    const fail = message => {
      socket.emit('transferResult', {
        ok: false,
        message
      });
    };

    if (
      !recipientId ||
      recipientId === sender.accountId
    ) {
      return fail('گیرنده معتبر نیست.');
    }

    if (
      !Number.isSafeInteger(amount) ||
      amount <= 0 ||
      amount > MAX_MONEY
    ) {
      return fail('مبلغ معتبر نیست.');
    }

    const recipient = Array.from(players.values())
      .find(player => player.accountId === recipientId);

    if (!recipient) {
      return fail('این بازیکن آنلاین نیست.');
    }

    try {
      const result = await withAccountQueue(
        sender.accountId,
        async () => {
          if (databaseReady && pool) {
            const client = await pool.connect();

            try {
              await client.query('BEGIN');

              const ids = [
                sender.accountId,
                recipientId
              ].sort();

              const profiles = {};

              for (const id of ids) {
                const row = await client.query(
                  `SELECT save_data
                   FROM player_profiles
                   WHERE account_id=$1
                   FOR UPDATE`,
                  [id]
                );

                profiles[id] = row.rows[0]?.save_data || {};
              }

              const from = profiles[sender.accountId];
              const to = profiles[recipientId];

              const fromBalance = cleanMoney(from.money, 0);
              const toBalance = cleanMoney(to.money, 0);

              if (amount > fromBalance) {
                await client.query('ROLLBACK');
                return { error: 'موجودی کافی نیست.' };
              }

              if (toBalance + amount > MAX_MONEY) {
                await client.query('ROLLBACK');
                return {
                  error: 'موجودی گیرنده بیش از حد مجاز می‌شود.'
                };
              }

              from.money = fromBalance - amount;
              to.money = toBalance + amount;

              for (const id of ids) {
                await client.query(
                  `UPDATE player_profiles
                   SET save_data=$2::jsonb,
                       updated_at=NOW()
                   WHERE account_id=$1`,
                  [id, JSON.stringify(profiles[id])]
                );
              }

              await client.query('COMMIT');

              return {
                fromBalance: from.money,
                toBalance: to.money
              };

            } catch (error) {
              await client.query('ROLLBACK');
              throw error;
            } finally {
              client.release();
            }
          }

          return withLocalQueue(() => {
            const from = localProfiles[sender.accountId] || {};
            const to = localProfiles[recipientId] || {};

            const fromBalance = cleanMoney(from.money, 0);
            const toBalance = cleanMoney(to.money, 0);

            if (amount > fromBalance) {
              return { error: 'موجودی کافی نیست.' };
            }

            if (toBalance + amount > MAX_MONEY) {
              return {
                error: 'موجودی گیرنده بیش از حد مجاز می‌شود.'
              };
            }

            from.money = fromBalance - amount;
            to.money = toBalance + amount;

            localProfiles[sender.accountId] = from;
            localProfiles[recipientId] = to;

            persistLocalProfiles();

            return {
              fromBalance: from.money,
              toBalance: to.money
            };
          });
        }
      );

      if (result.error) return fail(result.error);

      socket.emit('transferResult', {
        ok: true,
        amount,
        recipientName: recipient.name,
        balance: result.fromBalance
      });

      for (const [id, online] of players) {
        if (online.accountId === recipientId) {
          io.to(id).emit('walletUpdate', {
            balance: result.toBalance
          });
        }
      }

    } catch (error) {
      console.error('transfer failed:', error);
      fail('انتقال انجام نشد. دوباره تلاش کن.');
    }
  });

  // Send house lots to the client
  socket.on('requestHouseLots', async () => {
    try {
      socket.emit('houseLots', await listHouseLots());
    } catch (error) {
      console.error('house list failed:', error);
      socket.emit('houseLots', []);
    }
  });

  // Buy a house
  socket.on('buyHouse', async request => {
    const player = players.get(socket.id);
    if (!player?.accountId) return;

    const lotId = Number(request?.lotId);
    const houseType = String(request?.houseType || '');

    if (
      !Number.isInteger(lotId) ||
      lotId < 0 ||
      lotId >= HOUSE_LOT_COUNT ||
      !Object.prototype.hasOwnProperty.call(
        HOUSE_TYPES,
        houseType
      )
    ) {
      socket.emit('houseActionResult', {
        ok: false,
        message: 'مدل خانه یا زمین معتبر نیست.'
      });
      return;
    }

    const price = HOUSE_TYPES[houseType];

    try {
      const result = await withAccountQueue(
        player.accountId,
        async () => {
          if (databaseReady && pool) {
            const client = await pool.connect();

            try {
              await client.query('BEGIN');

              const profileRow = await client.query(
                `SELECT save_data
                 FROM player_profiles
                 WHERE account_id=$1
                 FOR UPDATE`,
                [player.accountId]
              );

              if (!profileRow.rowCount) {
                throw new Error('profile_missing');
              }

              const profile =
                profileRow.rows[0].save_data || {};

              const balance = cleanMoney(profile.money, 0);

              if (balance < price) {
                await client.query('ROLLBACK');
                return {
                  error: 'سکه کافی برای خرید این خانه نداری.'
                };
              }

              const next = balance - price;
              profile.money = next;

              await client.query(
                `UPDATE player_profiles
                 SET save_data=$2::jsonb,
                     updated_at=NOW()
                 WHERE account_id=$1`,
                [player.accountId, JSON.stringify(profile)]
              );

              await client.query(
                `INSERT INTO city_houses(
                   lot_id,
                   owner_account_id,
                   owner_name,
                   house_type,
                   house_data,
                   updated_at
                 )
                 VALUES($1,$2,$3,$4,$5::jsonb,NOW())`,
                [
                  lotId,
                  player.accountId,
                  player.name,
                  houseType,
                  JSON.stringify({ furniture: [] })
                ]
              );

              await client.query('COMMIT');

              return { balance: next };

            } catch (error) {
              await client.query('ROLLBACK');

              if (error.code === '23505') {
                return {
                  error: 'این زمین قبلاً خریداری شده است.'
                };
              }

              throw error;
            } finally {
              client.release();
            }
          }

          return withLocalQueue(() => {
            if (localHouseLots.has(lotId)) {
              return {
                error: 'این زمین قبلاً خریداری شده است.'
              };
            }

            const profile =
              localProfiles[player.accountId] || {};

            const balance = cleanMoney(profile.money, 0);

            if (balance < price) {
              return {
                error: 'سکه کافی برای خرید این خانه نداری.'
              };
            }

            profile.money = balance - price;
            localProfiles[player.accountId] = profile;

            localHouseLots.set(lotId, {
              lotId,
              ownerAccountId: player.accountId,
              ownerName: player.name,
              houseType,
              houseData: { furniture: [] }
            });

            persistLocalProfiles();
            persistLocalWorld();

            return { balance: profile.money };
          });
        }
      );

      if (result.error) {
        socket.emit('houseActionResult', {
          ok: false,
          message: result.error
        });
        return;
      }

      socket.emit('houseActionResult', {
        ok: true,
        action: 'buy',
        lotId,
        balance: result.balance
      });

      io.emit('houseLots', await listHouseLots());

      socket.emit('walletBalance', {
        balance: result.balance
      });

    } catch (error) {
      console.error('buy house failed:', error);

      socket.emit('houseActionResult', {
        ok: false,
        message: 'خرید خانه انجام نشد؛ دوباره تلاش کن.'
      });
    }
  });

  // Buy furniture
  socket.on('buyHouseFurniture', async request => {
    const player = players.get(socket.id);
    if (!player?.accountId) return;

    const lotId = Number(request?.lotId);
    const itemId = String(request?.itemId || '');

    if (
      !Number.isInteger(lotId) ||
      lotId < 0 ||
      lotId >= HOUSE_LOT_COUNT ||
      !Object.prototype.hasOwnProperty.call(
        HOUSE_FURNITURE,
        itemId
      )
    ) {
      socket.emit('houseActionResult', {
        ok: false,
        message: 'وسیله معتبر نیست.'
      });
      return;
    }

    const price = HOUSE_FURNITURE[itemId];

    try {
      const result = await withAccountQueue(
        player.accountId,
        async () => {
          if (databaseReady && pool) {
            const client = await pool.connect();

            try {
              await client.query('BEGIN');

              const profileRow = await client.query(
                `SELECT save_data
                 FROM player_profiles
                 WHERE account_id=$1
                 FOR UPDATE`,
                [player.accountId]
              );

              if (!profileRow.rowCount) {
                throw new Error('profile_missing');
              }

              const profile =
                profileRow.rows[0].save_data || {};

              const balance = cleanMoney(profile.money, 0);

              const houseRow = await client.query(
                `SELECT owner_account_id, house_data
                 FROM city_houses
                 WHERE lot_id=$1
                 FOR UPDATE`,
                [lotId]
              );

              if (
                !houseRow.rowCount ||
                houseRow.rows[0].owner_account_id !== player.accountId
              ) {
                await client.query('ROLLBACK');

                return {
                  error: 'فقط صاحب خانه می‌تواند وسایل بخرد.'
                };
              }

              const houseData =
                houseRow.rows[0].house_data || {
                  furniture: []
                };

              houseData.furniture =
                Array.isArray(houseData.furniture)
                  ? houseData.furniture
                  : [];

              if (houseData.furniture.includes(itemId)) {
                await client.query('ROLLBACK');

                return {
                  error: 'این وسیله را قبلاً خریده‌ای.'
                };
              }

              if (balance < price) {
                await client.query('ROLLBACK');

                return { error: 'سکه کافی نداری.' };
              }

              profile.money = balance - price;
              houseData.furniture.push(itemId);

              await client.query(
                `UPDATE player_profiles
                 SET save_data=$2::jsonb,
                     updated_at=NOW()
                 WHERE account_id=$1`,
                [player.accountId, JSON.stringify(profile)]
              );

              await client.query(
                `UPDATE city_houses
                 SET house_data=$2::jsonb,
                     updated_at=NOW()
                 WHERE lot_id=$1`,
                [lotId, JSON.stringify(houseData)]
              );

              await client.query('COMMIT');

              return { balance: profile.money };

            } catch (error) {
              await client.query('ROLLBACK');
              throw error;
            } finally {
              client.release();
            }
          }

          return withLocalQueue(() => {
            const house = localHouseLots.get(lotId);

            if (
              !house ||
              house.ownerAccountId !== player.accountId
            ) {
              return {
                error: 'فقط صاحب خانه می‌تواند وسایل بخرد.'
              };
            }

            const profile =
              localProfiles[player.accountId] || {};

            const balance = cleanMoney(profile.money, 0);

            house.houseData = house.houseData || {
              furniture: []
            };

            house.houseData.furniture =
              Array.isArray(house.houseData.furniture)
                ? house.houseData.furniture
                : [];

            if (house.houseData.furniture.includes(itemId)) {
              return {
                error: 'این وسیله را قبلاً خریده‌ای.'
              };
            }

            if (balance < price) {
              return { error: 'سکه کافی نداری.' };
            }

            profile.money = balance - price;
            house.houseData.furniture.push(itemId);

            localProfiles[player.accountId] = profile;
            localHouseLots.set(lotId, house);

            persistLocalProfiles();
            persistLocalWorld();

            return { balance: profile.money };
          });
        }
      );

      if (result.error) {
        socket.emit('houseActionResult', {
          ok: false,
          message: result.error
        });
        return;
      }

      socket.emit('houseActionResult', {
        ok: true,
        action: 'furniture',
        lotId,
        itemId,
        balance: result.balance
      });

      io.emit('houseLots', await listHouseLots());

      socket.emit('walletBalance', {
        balance: result.balance
      });

    } catch (error) {
      console.error('buy furniture failed:', error);

      socket.emit('houseActionResult', {
        ok: false,
        message: 'خرید وسیله انجام نشد.'
      });
    }
  });

  // Yalda gift code: 2000 coins, one redemption per account
  socket.on('redeemGiftCode', async request => {
    const player = players.get(socket.id);
    if (!player?.accountId) return;

    const code = String(request?.code || '')
      .normalize('NFKC')
      .replace(/\s+/g, ' ')
      .trim();

    if (code !== YALDA_GIFT_CODE) {
      socket.emit('giftRedeemResult', {
        ok: false,
        message: 'کد هدیه معتبر نیست.'
      });
      return;
    }

    try {
      const result = await withAccountQueue(
        player.accountId,
        async () => {
          if (databaseReady && pool) {
            const client = await pool.connect();

            try {
              await client.query('BEGIN');

              const profileRow = await client.query(
                `SELECT save_data
                 FROM player_profiles
                 WHERE account_id=$1
                 FOR UPDATE`,
                [player.accountId]
              );

              if (!profileRow.rowCount) {
                throw new Error('profile_missing');
              }

              const profile =
                profileRow.rows[0].save_data || {};

              const used = await client.query(
                `INSERT INTO gift_redemptions(
                   account_id, code, amount
                 )
                 VALUES($1,$2,$3)
                 ON CONFLICT(account_id, code)
                 DO NOTHING
                 RETURNING account_id`,
                [
                  player.accountId,
                  code,
                  YALDA_GIFT_AMOUNT
                ]
              );

              if (!used.rowCount) {
                await client.query('ROLLBACK');

                return {
                  error: 'این کد را قبلاً استفاده کرده‌ای.'
                };
              }

              const balance = cleanMoney(profile.money, 0);

              profile.money = Math.min(
                MAX_MONEY,
                balance + YALDA_GIFT_AMOUNT
              );

              await client.query(
                `UPDATE player_profiles
                 SET save_data=$2::jsonb,
                     updated_at=NOW()
                 WHERE account_id=$1`,
                [player.accountId, JSON.stringify(profile)]
              );

              await client.query('COMMIT');

              return { balance: profile.money };

            } catch (error) {
              await client.query('ROLLBACK');
              throw error;
            } finally {
              client.release();
            }
          }

          return withLocalQueue(() => {
            const redemptionKey =
              player.accountId + '|' + code;

            if (localGiftRedemptions.has(redemptionKey)) {
              return {
                error: 'این کد را قبلاً استفاده کرده‌ای.'
              };
            }

            const profile =
              localProfiles[player.accountId] || {};

            const balance = cleanMoney(profile.money, 0);

            profile.money = Math.min(
              MAX_MONEY,
              balance + YALDA_GIFT_AMOUNT
            );

            localProfiles[player.accountId] = profile;
            localGiftRedemptions.add(redemptionKey);

            persistLocalProfiles();
            persistLocalWorld();

            return { balance: profile.money };
          });
        }
      );

      if (result.error) {
        socket.emit('giftRedeemResult', {
          ok: false,
          message: result.error
        });
        return;
      }

      socket.emit('giftRedeemResult', {
        ok: true,
        amount: YALDA_GIFT_AMOUNT,
        balance: result.balance
      });

      socket.emit('walletBalance', {
        balance: result.balance
      });

    } catch (error) {
      console.error('gift redemption failed:', error);

      socket.emit('giftRedeemResult', {
        ok: false,
        message: 'بررسی کد روی سرور انجام نشد؛ اتصال دیتابیس را بررسی کن.'
      });
    }
  });

  // Ping
  socket.on('pingCheck', callback => {
    if (typeof callback === 'function') {
      callback({ serverTime: Date.now() });
    }
  });

  // Player movement
  socket.on('move', position => {
    const player = players.get(socket.id);

    if (
      !player ||
      !position ||
      typeof position !== 'object'
    ) {
      return;
    }

    player.x = clamp(position.x, -280, 330);
    player.y = clamp(position.y, -10, 100);
    player.z = clamp(position.z, -145, 170);
    player.yaw = clamp(position.yaw, -1000, 1000);

    player.visible = position.visible !== false;
    player.moving = !!position.moving;

    if (
      Object.prototype.hasOwnProperty.call(
        position,
        'currentJob'
      )
    ) {
      player.currentJob = cleanJob(position.currentJob);
    }

    socket.broadcast.emit('playerMoved', player);
  });

  // Chat: include sender socket id.
  // The HTML uses this id to display the bubble above the sender.
  socket.on('chat', message => {
    const player = players.get(socket.id);
    if (!player) return;

    const cleanMessage = String(message || '')
      .replace(/[<>]/g, '')
      .trim()
      .slice(0, 200);

    if (!cleanMessage) return;

    io.emit('chat', {
      id: socket.id,
      name: player.name,
      message: cleanMessage,
      x: player.x,
      y: player.y,
      z: player.z
    });
  });

  // Disconnect
  socket.on('disconnect', () => {
    const player = players.get(socket.id);
    if (!player) return;

    players.delete(socket.id);

    if (
      accountSockets.get(player.accountId) === socket.id
    ) {
      accountSockets.delete(player.accountId);
    }

    io.emit('playerLeft', socket.id);
    broadcastWalletPlayers(io);
  });
});

// Start server
(async () => {
  await initializeDatabase();

  server.listen(PORT, '0.0.0.0', () => {
    console.log(
      `WOLF CITY ${SERVER_ID} started; ` +
      `capacity=${CAPACITY}; ` +
      `storageMode=${databaseReady ? 'postgresql' : 'local-json'}`
    );
  });
})().catch(error => {
  console.error('Server startup failed:', error);
  process.exit(1);
});

process.on('unhandledRejection', error => {
  console.error('Unhandled promise rejection:', error);
});
