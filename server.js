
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

const PORT = process.env.PORT || 3000;
const CAPACITY = 10;
const SERVER_ID = 'wolf-city';
const DATA_DIR = process.env.WOLF_DATA_DIR || __dirname;
const PROFILE_FILE = path.join(DATA_DIR, 'profiles.json');
const WORLD_FILE = path.join(DATA_DIR, 'world-state.json');

const players = new Map();
const localProfiles = Object.create(null);

const housePrices = {
  cottage: 1500,
  modern: 2600,
  villa: 4200,
  luxury: 6500
};

const furniturePrices = {
  sofa: 250,
  bed: 300,
  table: 180,
  tv: 450,
  plant: 100,
  rug: 220
};

let pool = null;
let databaseReady = false;
let worldState = { houses: createDefaultHouses() };
let writeQueue = Promise.resolve();

function createDefaultHouses() {
  return Array.from({ length: 6 }, (_, lotId) => ({
    lotId,
    ownerAccountId: null,
    ownerName: null,
    houseType: null,
    houseData: { furniture: [] }
  }));
}

function readJson(file, fallback) {
  try {
    if (!fs.existsSync(file)) return fallback;

    const parsed = JSON.parse(fs.readFileSync(file, 'utf8'));

    return parsed &&
      typeof parsed === 'object' &&
      !Array.isArray(parsed)
      ? parsed
      : fallback;

  } catch (error) {
    console.warn(`Could not read ${path.basename(file)}:`, error.message);
    return fallback;
  }
}

function writeJson(file, value) {
  fs.mkdirSync(path.dirname(file), { recursive: true });

  const tempFile = `${file}.tmp`;

  fs.writeFileSync(tempFile, JSON.stringify(value), 'utf8');
  fs.renameSync(tempFile, file);
}

function saveLocalProfiles() {
  writeJson(PROFILE_FILE, localProfiles);
}

function saveLocalWorld() {
  writeJson(WORLD_FILE, worldState);
}

function enqueueWrite(task) {
  const result = writeQueue.then(task);

  writeQueue = result.catch(error => {
    console.error('Queued save failed:', error);
  });

  return result;
}

const cleanAccountId = id =>
  typeof id === 'string' &&
  /^WOLF-[0-9A-F]{10}$/.test(id)
    ? id
    : null;

const cleanName = name =>
  String(name || 'Player')
    .replace(/[<>]/g, '')
    .trim()
    .slice(0, 18) || 'Player';

const clamp = (value, min, max) =>
  Math.max(min, Math.min(max, Number(value) || 0));

const allowedJobs = ['chef', 'dealer', 'grocer'];

const cleanJob = job =>
  allowedJobs.includes(job) ? job : null;

const cleanSave = value => {
  if (
    !value ||
    typeof value !== 'object' ||
    Array.isArray(value)
  ) return {};

  const raw = JSON.stringify(value);

  if (raw.length > 700000) {
    throw new Error('save_too_large');
  }

  return JSON.parse(raw);
};

function cleanHouseLots(input) {
  const source = Array.isArray(input) ? input : [];

  return Array.from({ length: 6 }, (_, lotId) => {
    const raw = source.find(
      item => Number(item?.lotId) === lotId
    ) || {};

    const furniture =
      Array.isArray(raw.houseData?.furniture)
        ? [
            ...new Set(
              raw.houseData.furniture.filter(id =>
                Object.prototype.hasOwnProperty.call(
                  furniturePrices,
                  id
                )
              )
            )
          ]
        : [];

    return {
      lotId,
      ownerAccountId: cleanAccountId(raw.ownerAccountId),
      ownerName: raw.ownerAccountId
        ? cleanName(raw.ownerName)
        : null,
      houseType: Object.prototype.hasOwnProperty.call(
        housePrices,
        raw.houseType
      )
        ? raw.houseType
        : null,
      houseData: { furniture }
    };
  });
}

async function getProfile(accountId) {
  if (databaseReady && pool) {
    try {
      const result = await pool.query(
        'SELECT save_data FROM player_profiles WHERE account_id = $1',
        [accountId]
      );

      if (result.rows[0]?.save_data) {
        localProfiles[accountId] = result.rows[0].save_data;

        try {
          saveLocalProfiles();
        } catch (error) {
          console.warn(
            'Local profile backup failed:',
            error.message
          );
        }

        return result.rows[0].save_data;
      }

    } catch (error) {
      databaseReady = false;

      console.error(
        'Postgres unavailable; switching to JSON storage:',
        error.message
      );
    }
  }

  return localProfiles[accountId] || null;
}

async function putProfile(accountId, data) {
  localProfiles[accountId] = data;

  let localWriteError = null;

  try {
    saveLocalProfiles();
  } catch (error) {
    localWriteError = error;

    console.error(
      'Local profile save failed:',
      error.message
    );
  }

  if (databaseReady && pool) {
    try {
      await pool.query(`
        INSERT INTO player_profiles(
          account_id,
          save_data,
          updated_at
        )
        VALUES($1, $2::jsonb, NOW())

        ON CONFLICT(account_id)
        DO UPDATE SET
          save_data = EXCLUDED.save_data,
          updated_at = NOW()
      `, [accountId, JSON.stringify(data)]);

      return;

    } catch (error) {
      databaseReady = false;

      console.error(
        'Postgres save failed; continuing with JSON storage:',
        error.message
      );
    }
  }

  if (localWriteError) throw localWriteError;
}

async function saveWorldState() {
  worldState.houses = cleanHouseLots(worldState.houses);

  let localWriteError = null;

  try {
    saveLocalWorld();
  } catch (error) {
    localWriteError = error;

    console.error(
      'Local world save failed:',
      error.message
    );
  }

  if (databaseReady && pool) {
    try {
      await pool.query(`
        INSERT INTO wolf_world_state(
          state_key,
          state_data,
          updated_at
        )
        VALUES('houses', $1::jsonb, NOW())

        ON CONFLICT(state_key)
        DO UPDATE SET
          state_data = EXCLUDED.state_data,
          updated_at = NOW()
      `, [JSON.stringify({
        houses: worldState.houses
      })]);

      return;

    } catch (error) {
      databaseReady = false;

      console.error(
        'Postgres world save failed; continuing with JSON storage:',
        error.message
      );
    }
  }

  if (localWriteError) throw localWriteError;
}

async function initializeStorage() {
  Object.assign(
    localProfiles,
    readJson(PROFILE_FILE, {})
  );

  const localWorld = readJson(WORLD_FILE, {});

  worldState.houses = cleanHouseLots(localWorld.houses);

  if (!process.env.DATABASE_URL) {
    console.warn(
      'DATABASE_URL missing. Using local JSON save files.'
    );

    return;
  }

  try {
    const { Pool } = require('pg');

    pool = new Pool({
      connectionString: process.env.DATABASE_URL,
      ssl: { rejectUnauthorized: false },
      connectionTimeoutMillis: 5000,
      idleTimeoutMillis: 30000,
      max: 5
    });

    await pool.query(`
      CREATE TABLE IF NOT EXISTS player_profiles (
        account_id TEXT PRIMARY KEY,
        save_data JSONB NOT NULL DEFAULT '{}'::jsonb,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )
    `);

    await pool.query(`
      CREATE TABLE IF NOT EXISTS wolf_world_state (
        state_key TEXT PRIMARY KEY,
        state_data JSONB NOT NULL DEFAULT '{}'::jsonb,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )
    `);

    // Copy JSON profiles into an empty database
    // without replacing existing database records.
    for (const [accountId, data] of Object.entries(localProfiles)) {
      await pool.query(`
        INSERT INTO player_profiles(
          account_id,
          save_data,
          updated_at
        )
        VALUES($1, $2::jsonb, NOW())

        ON CONFLICT(account_id) DO NOTHING
      `, [accountId, JSON.stringify(data)]);
    }

    // Refresh local backup from Postgres.
    const profileRows = await pool.query(
      'SELECT account_id, save_data FROM player_profiles'
    );

    for (const row of profileRows.rows) {
      localProfiles[row.account_id] = row.save_data;
    }

    saveLocalProfiles();

    const worldResult = await pool.query(
      "SELECT state_data FROM wolf_world_state WHERE state_key = 'houses'"
    );

    if (worldResult.rows[0]?.state_data) {
      worldState.houses = cleanHouseLots(
        worldResult.rows[0].state_data.houses
      );

    } else {
      await pool.query(`
        INSERT INTO wolf_world_state(
          state_key,
          state_data,
          updated_at
        )
        VALUES('houses', $1::jsonb, NOW())

        ON CONFLICT(state_key) DO NOTHING
      `, [JSON.stringify({
        houses: worldState.houses
      })]);
    }

    saveLocalWorld();

    databaseReady = true;

    console.log(
      'Postgres storage ready; local JSON backup is also active.'
    );

  } catch (error) {
    databaseReady = false;

    console.warn(
      'Postgres is unavailable. WOLF CITY will use local JSON files:',
      error.message
    );
  }
}

const io = new Server(server, {
  cors: { origin: '*' },
  pingInterval: 25000,
  pingTimeout: 20000
});

app.get('/', (req, res) => {
  res.send('WOLF CITY SERVER IS ONLINE!');
});

app.get('/status', (req, res) => {
  res.json({
    name: 'wolf.city',
    online: true,
    serverId: SERVER_ID,
    players: players.size,
    capacity: CAPACITY,
    persistentStorage: databaseReady,
    storageMode: databaseReady
      ? 'postgres+json-backup'
      : 'local-json'
  });
});

io.on('connection', socket => {

  // JOIN GAME
  socket.on('joinGame', async data => {
    if (players.has(socket.id)) return;

    if (players.size >= CAPACITY) {
      return socket.emit('joinRejected', {
        message: 'ظرفیت سرور تکمیل است.'
      });
    }

    if (data?.serverId && data.serverId !== SERVER_ID) {
      return socket.emit('joinRejected', {
        message: 'سرور انتخاب‌شده معتبر نیست.'
      });
    }

    const accountId = cleanAccountId(data?.accountId);

    if (!accountId) {
      return socket.emit('joinRejected', {
        message: 'شناسه حساب بازیکن معتبر نیست.'
      });
    }

    try {
      const saveData = await enqueueWrite(async () => {
        let saved = await getProfile(accountId);

        if (!saved) {
          saved = cleanSave(data?.initialSaveData || {});

          saved.version = 6;

          saved.profile = {
            ...(saved.profile || {}),
            accountId,
            playerName: cleanName(data?.name)
          };

          const initialMoney = Number(data?.initialBalance);

          saved.money =
            Number.isSafeInteger(initialMoney) &&
            initialMoney >= 0
              ? Math.min(initialMoney, 1000000000)
              : (
                  Number.isSafeInteger(Number(saved.money)) &&
                  Number(saved.money) >= 0
                    ? Number(saved.money)
                    : 300
                );

          await putProfile(accountId, saved);
        }

        return saved;
      });

      const player = {
        id: socket.id,
        accountId,
        serverId: SERVER_ID,

        name: cleanName(
          data?.name || saveData.profile?.playerName
        ),

        skin: String(
          data?.skin ||
          saveData.profile?.selectedSkin ||
          'wanderer'
        ).slice(0, 32),

        x: clamp(data?.x, -280, 330),
        y: clamp(data?.y, -10, 100),
        z: clamp(data?.z, -145, 180),

        yaw: clamp(data?.yaw, -1000, 1000),
        visible: data?.visible !== false,
        moving: false,

        currentJob: cleanJob(
          data?.currentJob || saveData.currentJob
        )
      };

      players.set(socket.id, player);

      socket.emit('joined', {
        id: socket.id,
        serverId: SERVER_ID,
        players: Array.from(players.values())
      });

      socket.emit('playerDataLoaded', {
        data: saveData
      });

      socket.emit('walletBalance', {
        balance: Math.max(
          0,
          Math.floor(Number(saveData.money) || 0)
        )
      });

      socket.emit('houseLots', worldState.houses);

      socket.broadcast.emit('playerJoined', player);

      broadcastWalletPlayers();

    } catch (error) {
      console.error('join/load error:', error);

      socket.emit('joinRejected', {
        message: 'بارگذاری اطلاعات بازیکن ناموفق بود.'
      });
    }
  });

  // SAVE PLAYER INFORMATION
  socket.on('savePlayerData', async payload => {
    const player = players.get(socket.id);

    if (!player?.accountId) return;

    try {
      await enqueueWrite(async () => {
        const incoming = cleanSave(payload?.data);

        const old =
          await getProfile(player.accountId) || {};

        const data = {
          ...old,
          ...incoming
        };

        data.version = 6;

        data.profile = {
          ...(old.profile || {}),
          ...(incoming.profile || {}),
          accountId: player.accountId,
          playerName: player.name
        };

        // Do not let an old browser save roll back
        // a newer server wallet value.
        if (
          Number.isSafeInteger(Number(old.money)) &&
          Number(old.money) >= 0
        ) {
          data.money = Number(old.money);

        } else {
          const value = Number(incoming.money);

          data.money =
            Number.isSafeInteger(value) && value >= 0
              ? value
              : 300;
        }

        await putProfile(player.accountId, data);
      });

      socket.emit('playerDataSaved', {
        ok: true,
        updatedAt: Date.now()
      });

    } catch (error) {
      console.error('player data save failed:', error);

      socket.emit('playerDataSaved', {
        ok: false,
        message: 'ذخیره اطلاعات ناموفق بود.'
      });
    }
  });

  // SAVE MONEY
  socket.on('walletSync', async value => {
    const player = players.get(socket.id);

    if (!player?.accountId) return;

    const balance = Number(value?.balance);

    if (
      !Number.isSafeInteger(balance) ||
      balance < 0 ||
      balance > 1000000000
    ) return;

    try {
      await enqueueWrite(async () => {
        const data =
          await getProfile(player.accountId) || {};

        data.money = balance;

        data.profile = {
          ...(data.profile || {}),
          accountId: player.accountId,
          playerName: player.name
        };

        await putProfile(player.accountId, data);
      });

      socket.emit('walletBalance', { balance });

    } catch (error) {
      console.error('wallet save failed:', error);
    }
  });

  // TRANSFER MONEY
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
      amount <= 0
    ) {
      return fail('مبلغ معتبر نیست.');
    }

    const recipient = Array.from(players.values())
      .find(item => item.accountId === recipientId);

    if (!recipient) {
      return fail('این بازیکن آنلاین نیست.');
    }

    try {
      const result = await enqueueWrite(async () => {
        const senderData =
          await getProfile(sender.accountId) || {};

        const recipientData =
          await getProfile(recipientId) || {};

        const senderBalance = Math.max(
          0,
          Math.floor(Number(senderData.money) || 0)
        );

        const recipientBalance = Math.max(
          0,
          Math.floor(Number(recipientData.money) || 0)
        );

        if (amount > senderBalance) {
          return {
            ok: false,
            message: 'موجودی کافی نیست.'
          };
        }

        senderData.money = senderBalance - amount;
        recipientData.money = recipientBalance + amount;

        await putProfile(sender.accountId, senderData);
        await putProfile(recipientId, recipientData);

        return {
          ok: true,
          senderBalance: senderData.money,
          recipientBalance: recipientData.money
        };
      });

      if (!result.ok) {
        return fail(result.message);
      }

      socket.emit('transferResult', {
        ok: true,
        amount,
        recipientName: recipient.name,
        balance: result.senderBalance
      });

      for (const [id, online] of players) {
        if (online.accountId === recipientId) {
          io.to(id).emit('walletUpdate', {
            balance: result.recipientBalance
          });
        }
      }

    } catch (error) {
      console.error('transfer failed:', error);

      fail('انتقال انجام نشد. دوباره تلاش کن.');
    }
  });

  // SEND HOUSE DATA
  socket.on('requestHouseLots', () => {
    socket.emit('houseLots', worldState.houses);
  });

  // BUY HOUSE
  socket.on('buyHouse', async request => {
    const player = players.get(socket.id);

    if (!player?.accountId) return;

    const lotId = Number(request?.lotId);
    const houseType = String(request?.houseType || '');
    const price = housePrices[houseType];

    const fail = message => {
      socket.emit('houseActionResult', {
        ok: false,
        action: 'buy',
        message
      });
    };

    if (
      !Number.isInteger(lotId) ||
      lotId < 0 ||
      lotId >= 6 ||
      !price
    ) {
      return fail('انتخاب خانه معتبر نیست.');
    }

    try {
      const result = await enqueueWrite(async () => {
        const lot = worldState.houses[lotId];

        if (lot?.ownerAccountId) {
          return {
            ok: false,
            message: 'این زمین قبلاً خریداری شده است.'
          };
        }

        const data =
          await getProfile(player.accountId) || {};

        const balance = Math.max(
          0,
          Math.floor(Number(data.money) || 0)
        );

        if (balance < price) {
          return {
            ok: false,
            message: 'سکه کافی نداری.'
          };
        }

        data.money = balance - price;

        data.profile = {
          ...(data.profile || {}),
          accountId: player.accountId,
          playerName: player.name
        };

        worldState.houses[lotId] = {
          lotId,
          ownerAccountId: player.accountId,
          ownerName: player.name,
          houseType,
          houseData: {
            furniture: []
          }
        };

        await putProfile(player.accountId, data);
        await saveWorldState();

        return {
          ok: true,
          balance: data.money
        };
      });

      if (!result.ok) {
        return fail(result.message);
      }

      socket.emit('houseActionResult', {
        ok: true,
        action: 'buy',
        balance: result.balance
      });

      socket.emit('walletUpdate', {
        balance: result.balance
      });

      io.emit('houseLots', worldState.houses);

    } catch (error) {
      console.error('buyHouse failed:', error);

      fail('ثبت خرید خانه انجام نشد؛ دوباره تلاش کن.');
    }
  });

  // BUY HOUSE FURNITURE
  socket.on('buyHouseFurniture', async request => {
    const player = players.get(socket.id);

    if (!player?.accountId) return;

    const lotId = Number(request?.lotId);
    const itemId = String(request?.itemId || '');
    const price = furniturePrices[itemId];

    const fail = message => {
      socket.emit('houseActionResult', {
        ok: false,
        action: 'furniture',
        message
      });
    };

    if (
      !Number.isInteger(lotId) ||
      lotId < 0 ||
      lotId >= 6 ||
      !price
    ) {
      return fail('وسیله انتخاب‌شده معتبر نیست.');
    }

    try {
      const result = await enqueueWrite(async () => {
        const lot = worldState.houses[lotId];

        if (
          !lot ||
          lot.ownerAccountId !== player.accountId
        ) {
          return {
            ok: false,
            message: 'فقط صاحب خانه می‌تواند وسیله بخرد.'
          };
        }

        const furniture = Array.isArray(
          lot.houseData?.furniture
        )
          ? lot.houseData.furniture
          : [];

        if (furniture.includes(itemId)) {
          return {
            ok: false,
            message: 'این وسیله قبلاً خریداری شده است.'
          };
        }

        const data =
          await getProfile(player.accountId) || {};

        const balance = Math.max(
          0,
          Math.floor(Number(data.money) || 0)
        );

        if (balance < price) {
          return {
            ok: false,
            message: 'سکه کافی نداری.'
          };
        }

        data.money = balance - price;

        lot.houseData = {
          ...(lot.houseData || {}),
          furniture: [...furniture, itemId]
        };

        await putProfile(player.accountId, data);
        await saveWorldState();

        return {
          ok: true,
          balance: data.money
        };
      });

      if (!result.ok) {
        return fail(result.message);
      }

      socket.emit('houseActionResult', {
        ok: true,
        action: 'furniture',
        balance: result.balance
      });

      socket.emit('walletUpdate', {
        balance: result.balance
      });

      io.emit('houseLots', worldState.houses);

    } catch (error) {
      console.error('buyHouseFurniture failed:', error);

      fail('ذخیره وسیله خانه انجام نشد؛ دوباره تلاش کن.');
    }
  });

  // PING
  socket.on('pingCheck', callback => {
    if (typeof callback === 'function') {
      callback({ serverTime: Date.now() });
    }
  });

  // PLAYER MOVEMENT
  socket.on('move', position => {
    const player = players.get(socket.id);

    if (!player || !position) return;

    player.x = clamp(position.x, -280, 330);
    player.y = clamp(position.y, -10, 100);
    player.z = clamp(position.z, -145, 180);

    player.yaw = clamp(position.yaw, -1000, 1000);
    player.visible = position.visible !== false;
    player.moving = !!position.moving;

    if ('currentJob' in position) {
      player.currentJob = cleanJob(position.currentJob);
    }

    socket.broadcast.emit('playerMoved', player);
  });

  // CHAT
  socket.on('chat', message => {
    const player = players.get(socket.id);

    if (!player) return;

    const cleanMessage = String(message || '')
      .replace(/[<>]/g, '')
      .trim()
      .slice(0, 200);

    if (cleanMessage) {
      io.emit('chat', {
        name: player.name,
        message: cleanMessage
      });
    }
  });

  // DISCONNECT
  socket.on('disconnect', () => {
    if (players.delete(socket.id)) {
      io.emit('playerLeft', socket.id);
      broadcastWalletPlayers();
    }
  });
});

function broadcastWalletPlayers() {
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

(async () => {
  await initializeStorage();

  server.listen(PORT, '0.0.0.0', () => {
    console.log(
      `WOLF CITY wolf.city server started on port ${PORT}`
    );

    console.log(
      `Storage mode: ${
        databaseReady
          ? 'Postgres + local JSON backup'
          : 'local JSON fallback'
      }`
    );
  });

})().catch(error => {
  console.error('Startup failed:', error);
  process.exit(1);
});
