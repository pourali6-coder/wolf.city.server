
'use strict';

const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const cors = require('cors');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const app = express();
const server = http.createServer(app);
app.use(cors());
app.use(express.json({ limit: '1mb' }));

const PORT = Number(process.env.PORT) || 3000;
const CAPACITY = Math.max(1, Math.min(50, Number(process.env.SERVER_CAPACITY) || 10));
const SERVER_ID = 'wolf-city';
const MAX_MONEY = 1000000000;
const MAX_PROFILE_BYTES = 500000;
const MAX_BILLBOARD_BYTES = 5 * 1024 * 1024;
const MAX_HOUSE_LOTS = 6;

const YALDA_CODE = 'یلدا مبارک';
const YALDA_REWARD = 2000;

// رمز محرمانه باید در Environment پنل Render تنظیم شود.
const OPERATOR_SECRET = String(process.env.OPERATOR_SECRET || '');

const players = new Map();
const accountSockets = new Map();
const accountQueues = new Map();

const localProfiles = {};
const PROFILE_FILE = path.join(__dirname, 'profiles.json');
const WORLD_FILE = path.join(__dirname, 'world-state.json');

let localWorld = {
  houses: {},
  giftRedemptions: {},
  billboard: null
};

let pool = null;

// اتصال PostgreSQL
if (process.env.DATABASE_URL) {
  const { Pool } = require('pg');

  pool = new Pool({
    connectionString: process.env.DATABASE_URL,
    ssl: { rejectUnauthorized: false },
    max: 10,
    idleTimeoutMillis: 30000,
    connectionTimeoutMillis: 10000
  });
}

// بازیابی اطلاعات قبلی فایل محلی
try {
  const oldProfiles = JSON.parse(
    fs.readFileSync(PROFILE_FILE, 'utf8')
  );

  if (
    oldProfiles &&
    typeof oldProfiles === 'object' &&
    !Array.isArray(oldProfiles)
  ) {
    Object.assign(localProfiles, oldProfiles);
  }
} catch (_) {}

// بازیابی اطلاعات دنیای بازی
try {
  const savedWorld = JSON.parse(
    fs.readFileSync(WORLD_FILE, 'utf8')
  );

  if (savedWorld && typeof savedWorld === 'object') {
    localWorld = {
      houses: savedWorld.houses || {},
      giftRedemptions: savedWorld.giftRedemptions || {},
      billboard:
        typeof savedWorld.billboard === 'string'
          ? savedWorld.billboard
          : null
    };
  }
} catch (_) {}

if (!pool) {
  console.warn(
    'WARNING: DATABASE_URL is missing. ' +
    'JSON fallback is not durable on Render without a persistent disk.'
  );
}

if (!OPERATOR_SECRET) {
  console.warn(
    'WARNING: OPERATOR_SECRET is not set. ' +
    'Server-side operator authentication is disabled.'
  );
}

// تنظیمات Socket.IO
const io = new Server(server, {
  cors: { origin: '*' },
  pingInterval: 25000,
  pingTimeout: 20000,
  maxHttpBufferSize: 8 * 1024 * 1024
});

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

const ALLOWED_JOBS = new Set([
  'chef',
  'dealer',
  'grocer'
]);

// ابزارهای کمکی
function isObject(value) {
  return !!value &&
    typeof value === 'object' &&
    !Array.isArray(value);
}

function clone(value) {
  return JSON.parse(JSON.stringify(value));
}

function cleanAccountId(id) {
  return typeof id === 'string' &&
    /^WOLF-[0-9A-F]{10}$/.test(id)
      ? id
      : null;
}

function cleanName(name) {
  return String(name || 'Player')
    .replace(/[<>]/g, '')
    .trim()
    .slice(0, 18) || 'Player';
}

function cleanJob(job) {
  return ALLOWED_JOBS.has(job) ? job : null;
}

function toMoney(value) {
  const n = Number(value);

  if (!Number.isSafeInteger(n) || n < 0) {
    return null;
  }

  return Math.min(n, MAX_MONEY);
}

function clamp(value, min, max) {
  const n = Number(value);

  return Math.max(
    min,
    Math.min(max, Number.isFinite(n) ? n : 0)
  );
}

function cleanSave(value) {
  if (!isObject(value)) return {};

  const raw = JSON.stringify(value);

  if (Buffer.byteLength(raw, 'utf8') > MAX_PROFILE_BYTES) {
    throw new Error('save_too_large');
  }

  return JSON.parse(raw);
}

function normalizeGiftCode(value) {
  return String(value || '')
    .normalize('NFKC')
    .replace(/\s+/g, ' ')
    .trim();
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

// جلوگیری از تداخل ذخیره‌های هم‌زمان یک حساب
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

// صف ذخیره‌سازی فایل محلی
let localQueue = Promise.resolve();

function withLocalQueue(task) {
  const current = localQueue.then(task, task);
  localQueue = current.catch(() => {});
  return current;
}

function initialProfile(
  accountId,
  name,
  suppliedSave,
  suppliedBalance
) {
  const data = cleanSave(suppliedSave || {});
  const profile = isObject(data.profile)
    ? data.profile
    : {};

  data.version = 6;

  data.profile = {
    ...profile,
    accountId,
    playerName: cleanName(name)
  };

  const savedBalance = toMoney(data.money);

  data.money =
    savedBalance === null
      ? (toMoney(suppliedBalance) ?? 1000)
      : savedBalance;

  return data;
}

function normalizeHouse(lotId, row) {
  if (!row) {
    return {
      lotId,
      ownerAccountId: null,
      ownerName: null,
      houseType: null,
      houseData: { furniture: [] }
    };
  }

  const data = isObject(row.houseData)
    ? row.houseData
    : isObject(row.house_data)
      ? row.house_data
      : {};

  return {
    lotId: Number(row.lotId ?? row.lot_id ?? lotId),

    ownerAccountId:
      row.ownerAccountId ??
      row.owner_account_id ??
      null,

    ownerName:
      row.ownerName ??
      row.owner_name ??
      null,

    houseType:
      row.houseType ??
      row.house_type ??
      null,

    houseData: {
      furniture: Array.isArray(data.furniture)
        ? [
            ...new Set(
              data.furniture.filter(item =>
                Object.prototype.hasOwnProperty.call(
                  HOUSE_FURNITURE,
                  item
                )
              )
            )
          ]
        : []
    }
  };
}

function broadcastWalletPlayers() {
  io.emit(
    'walletPlayers',
    Array.from(players.values())
      .filter(p => p.accountId)
      .map(p => ({
        accountId: p.accountId,
        name: p.name
      }))
  );
}

function emitHouseResult(socket, payload) {
  socket.emit('houseActionResult', payload);
}

// ساخت جدول‌ها بدون حذف اطلاعات قبلی
async function initializeDatabase() {
  if (!pool) return;

  await pool.query(`
    CREATE TABLE IF NOT EXISTS player_profiles (
      account_id TEXT PRIMARY KEY,
      save_data JSONB NOT NULL DEFAULT '{}'::jsonb,
      updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
  `);

  await pool.query(`
    ALTER TABLE player_profiles
    ADD COLUMN IF NOT EXISTS updated_at
    TIMESTAMPTZ NOT NULL DEFAULT NOW()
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
    ALTER TABLE city_houses
    ADD COLUMN IF NOT EXISTS updated_at
    TIMESTAMPTZ NOT NULL DEFAULT NOW()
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

  await pool.query(`
    CREATE TABLE IF NOT EXISTS city_settings (
      setting_key TEXT PRIMARY KEY,
      setting_value JSONB NOT NULL,
      updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
  `);

  console.log(
    'PostgreSQL tables are ready. Existing player data is preserved.'
  );
}

async function getHouseLots() {
  if (pool) {
    const result = await pool.query(
      `SELECT lot_id, owner_account_id, owner_name,
              house_type, house_data
       FROM city_houses
       WHERE lot_id >= 0 AND lot_id < $1
       ORDER BY lot_id`,
      [MAX_HOUSE_LOTS]
    );

    const rows = new Map(
      result.rows.map(row => [
        Number(row.lot_id),
        row
      ])
    );

    return Array.from(
      { length: MAX_HOUSE_LOTS },
      (_, id) => normalizeHouse(id, rows.get(id))
    );
  }

  return Array.from(
    { length: MAX_HOUSE_LOTS },
    (_, id) =>
      normalizeHouse(
        id,
        localWorld.houses[String(id)] || null
      )
  );
}

// مدیریت تصویر مشترک بیلبورد
async function getBillboardImage() {
  if (pool) {
    const result = await pool.query(
      `SELECT setting_value
       FROM city_settings
       WHERE setting_key = $1`,
      ['billboard_image']
    );

    return result.rows[0]?.setting_value?.dataUrl || null;
  }

  return localWorld.billboard || null;
}

async function setBillboardImage(dataUrl) {
  if (pool) {
    await pool.query(
      `INSERT INTO city_settings(
         setting_key, setting_value, updated_at
       )
       VALUES($1, $2::jsonb, NOW())
       ON CONFLICT(setting_key)
       DO UPDATE SET
         setting_value = EXCLUDED.setting_value,
         updated_at = NOW()`,
      [
        'billboard_image',
        JSON.stringify({ dataUrl })
      ]
    );
  } else {
    await withLocalQueue(() => {
      localWorld.billboard = dataUrl;
      writeJsonAtomic(WORLD_FILE, localWorld);
    });
  }
}

async function deleteBillboardImage() {
  if (pool) {
    await pool.query(
      'DELETE FROM city_settings WHERE setting_key = $1',
      ['billboard_image']
    );
  } else {
    await withLocalQueue(() => {
      localWorld.billboard = null;
      writeJsonAtomic(WORLD_FILE, localWorld);
    });
  }
}

function parseImageDataUrl(value) {
  if (typeof value !== 'string') return null;

  const match = value.match(
    /^data:(image\/(?:png|jpeg|webp));base64,([A-Za-z0-9+/]+={0,2})$/
  );

  if (!match) return null;

  const mime = match[1];
  const bytes = Buffer.from(match[2], 'base64');

  if (
    !bytes.length ||
    bytes.length > MAX_BILLBOARD_BYTES
  ) {
    return null;
  }

  const isPng =
    mime === 'image/png' &&
    bytes.length >= 8 &&
    bytes.subarray(0, 8).equals(
      Buffer.from([
        137, 80, 78, 71, 13, 10, 26, 10
      ])
    );

  const isJpeg =
    mime === 'image/jpeg' &&
    bytes.length >= 3 &&
    bytes[0] === 0xff &&
    bytes[1] === 0xd8 &&
    bytes[2] === 0xff;

  const isWebp =
    mime === 'image/webp' &&
    bytes.length >= 12 &&
    bytes.toString('ascii', 0, 4) === 'RIFF' &&
    bytes.toString('ascii', 8, 12) === 'WEBP';

  return (isPng || isJpeg || isWebp)
    ? value
    : null;
}

function secureEquals(a, b) {
  const aa = Buffer.from(String(a || ''), 'utf8');
  const bb = Buffer.from(String(b || ''), 'utf8');

  return (
    aa.length === bb.length &&
    aa.length > 0 &&
    crypto.timingSafeEqual(aa, bb)
  );
}

// وضعیت سرور
app.get('/', (_req, res) => {
  res.send('WOLF CITY SERVER IS ONLINE!');
});

app.get('/status', async (_req, res) => {
  let databaseReady = false;

  if (pool) {
    try {
      await pool.query('SELECT 1');
      databaseReady = true;
    } catch (_) {}
  }

  res.json({
    name: 'wolf.city',
    online: true,
    serverId: SERVER_ID,
    players: players.size,
    capacity: CAPACITY,
    persistentStorage: !!pool && databaseReady,
    databaseReady,
    billboardSync: !!pool,
    operatorAuthConfigured: !!OPERATOR_SECRET
  });
});

// رویدادهای بازیکنان
io.on('connection', socket => {

  // ورود امن اپراتور برای امکانات سروری
  socket.on('operatorAuth', payload => {
    if (
      !OPERATOR_SECRET ||
      !secureEquals(payload?.secret, OPERATOR_SECRET)
    ) {
      socket.data.isOperator = false;

      socket.emit('operatorAuthResult', {
        ok: false,
        message: 'احراز هویت اپراتور انجام نشد.'
      });

      return;
    }

    socket.data.isOperator = true;

    socket.emit('operatorAuthResult', {
      ok: true
    });
  });

  // ورود بازیکن
  socket.on('joinGame', async data => {
    if (players.has(socket.id)) return;

    if (players.size >= CAPACITY) {
      return socket.emit('joinRejected', {
        message: 'ظرفیت سرور تکمیل است.'
      });
    }

    if (
      data?.serverId &&
      data.serverId !== SERVER_ID
    ) {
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

    if (accountSockets.has(accountId)) {
      return socket.emit('joinRejected', {
        message: 'این حساب از دستگاه دیگری وارد بازی شده است.'
      });
    }

    accountSockets.set(accountId, socket.id);

    try {
      let saveData;

      const newProfile = initialProfile(
        accountId,
        data?.name,
        data?.initialSaveData,
        data?.initialBalance
      );

      if (pool) {
        const client = await pool.connect();

        try {
          await client.query('BEGIN');

          await client.query(
            `INSERT INTO player_profiles(
               account_id, save_data, updated_at
             )
             VALUES($1, $2::jsonb, NOW())
             ON CONFLICT(account_id) DO NOTHING`,
            [
              accountId,
              JSON.stringify(newProfile)
            ]
          );

          const result = await client.query(
            `SELECT save_data
             FROM player_profiles
             WHERE account_id = $1
             FOR UPDATE`,
            [accountId]
          );

          saveData =
            result.rows[0]?.save_data || newProfile;

          await client.query('COMMIT');
        } catch (error) {
          await client.query('ROLLBACK');
          throw error;
        } finally {
          client.release();
        }
      } else {
        saveData = await withLocalQueue(() => {
          if (!localProfiles[accountId]) {
            localProfiles[accountId] = newProfile;
            writeJsonAtomic(PROFILE_FILE, localProfiles);
          }

          return clone(localProfiles[accountId]);
        });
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

      socket.emit('joined', {
        id: socket.id,
        serverId: SERVER_ID,
        players: Array.from(players.values())
      });

      socket.emit('playerDataLoaded', {
        data: saveData
      });

      socket.emit('walletBalance', {
        balance: toMoney(saveData.money) ?? 0
      });

      socket.broadcast.emit('playerJoined', player);

      broadcastWalletPlayers();

      // ارسال تصویر بیلبورد برای نسخه‌های HTML دارای پشتیبانی سروری
      try {
        const billboard = await getBillboardImage();

        socket.emit('billboardImage', {
          dataUrl: billboard
        });
      } catch (error) {
        console.error('Billboard load failed:', error);
      }

    } catch (error) {
      accountSockets.delete(accountId);

      socket.emit('joinRejected', {
        message: 'بارگذاری اطلاعات بازیکن ناموفق بود.'
      });

      console.error('join/load error:', error);
    }
  });

  // ذخیره اطلاعات بازیکن
  socket.on('savePlayerData', async payload => {
    const player = players.get(socket.id);

    if (!player?.accountId) return;

    try {
      const incoming = cleanSave(payload?.data);

      incoming.version = 6;

      incoming.profile = {
        ...(isObject(incoming.profile)
          ? incoming.profile
          : {}),
        accountId: player.accountId,
        playerName: player.name
      };

      await withAccountQueue(
        player.accountId,
        async () => {
          if (pool) {
            const client = await pool.connect();

            try {
              await client.query('BEGIN');

              const result = await client.query(
                `SELECT save_data
                 FROM player_profiles
                 WHERE account_id = $1
                 FOR UPDATE`,
                [player.accountId]
              );

              const old =
                result.rows[0]?.save_data || {};

              // موجودی قبلی سرور با ذخیره قدیمی مرورگر جایگزین نشود.
              if (old.money !== undefined) {
                incoming.money = toMoney(old.money) ?? 0;
              }

              await client.query(
                `INSERT INTO player_profiles(
                   account_id, save_data, updated_at
                 )
                 VALUES($1, $2::jsonb, NOW())
                 ON CONFLICT(account_id)
                 DO UPDATE SET
                   save_data = EXCLUDED.save_data,
                   updated_at = NOW()`,
                [
                  player.accountId,
                  JSON.stringify(incoming)
                ]
              );

              await client.query('COMMIT');
            } catch (error) {
              await client.query('ROLLBACK');
              throw error;
            } finally {
              client.release();
            }
          } else {
            await withLocalQueue(() => {
              const old =
                localProfiles[player.accountId] || {};

              if (old.money !== undefined) {
                incoming.money = toMoney(old.money) ?? 0;
              }

              localProfiles[player.accountId] = incoming;

              writeJsonAtomic(
                PROFILE_FILE,
                localProfiles
              );
            });
          }
        }
      );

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

  // سازگاری با HTML فعلی بازی:
  // کلاینت موجودی نهایی را ارسال می‌کند.
  // برای جلوگیری از تقلب اقتصادی کامل، بعداً باید رویدادهای
  // جداگانه خرید، دریافت جایزه و خرج‌کردن به سرور منتقل شوند.
  socket.on('walletSync', async payload => {
    const player = players.get(socket.id);

    if (!player?.accountId) return;

    const balance = toMoney(payload?.balance);

    if (balance === null) return;

    try {
      await withAccountQueue(
        player.accountId,
        async () => {
          if (pool) {
            const client = await pool.connect();

            try {
              await client.query('BEGIN');

              await client.query(
                `INSERT INTO player_profiles(
                   account_id, save_data, updated_at
                 )
                 VALUES(
                   $1,
                   jsonb_build_object('money', $2::bigint),
                   NOW()
                 )
                 ON CONFLICT(account_id) DO NOTHING`,
                [player.accountId, balance]
              );

              const result = await client.query(
                `SELECT save_data
                 FROM player_profiles
                 WHERE account_id = $1
                 FOR UPDATE`,
                [player.accountId]
              );

              const data =
                result.rows[0]?.save_data || {};

              data.money = balance;

              await client.query(
                `UPDATE player_profiles
                 SET save_data = $2::jsonb,
                     updated_at = NOW()
                 WHERE account_id = $1`,
                [
                  player.accountId,
                  JSON.stringify(data)
                ]
              );

              await client.query('COMMIT');
            } catch (error) {
              await client.query('ROLLBACK');
              throw error;
            } finally {
              client.release();
            }
          } else {
            await withLocalQueue(() => {
              const data =
                localProfiles[player.accountId] || {};

              data.money = balance;

              localProfiles[player.accountId] = data;

              writeJsonAtomic(
                PROFILE_FILE,
                localProfiles
              );
            });
          }
        }
      );

      socket.emit('walletBalance', { balance });

    } catch (error) {
      console.error('walletSync failed:', error);
    }
  });

  // انتقال پول بین بازیکنان
  socket.on('transferRequest', async request => {
    const sender = players.get(socket.id);

    if (!sender?.accountId) return;

    const recipientId = cleanAccountId(
      request?.recipientAccountId
    );

    const amount = toMoney(request?.amount);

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

    if (!amount || amount <= 0) {
      return fail('مبلغ معتبر نیست.');
    }

    const recipient = Array.from(players.values())
      .find(p => p.accountId === recipientId);

    if (!recipient) {
      return fail('این بازیکن آنلاین نیست.');
    }

    try {
      const resultData = await withAccountQueue(
        sender.accountId,
        async () => {
          if (pool) {
            const client = await pool.connect();

            try {
              await client.query('BEGIN');

              // قفل‌کردن همیشه با ترتیب یکسان برای جلوگیری از deadlock
              const ids = [
                sender.accountId,
                recipientId
              ].sort();

              const rows = {};

              for (const id of ids) {
                const row = await client.query(
                  `SELECT save_data
                   FROM player_profiles
                   WHERE account_id = $1
                   FOR UPDATE`,
                  [id]
                );

                if (!row.rowCount) {
                  throw new Error('profile_missing');
                }

                rows[id] = row.rows[0].save_data || {};
              }

              const from = rows[sender.accountId];
              const to = rows[recipientId];

              const fromBalance =
                toMoney(from.money) ?? 0;

              const toBalance =
                toMoney(to.money) ?? 0;

              if (amount > fromBalance) {
                await client.query('ROLLBACK');

                return {
                  error: 'موجودی کافی نیست.'
                };
              }

              if (toBalance > MAX_MONEY - amount) {
                await client.query('ROLLBACK');

                return {
                  error: 'موجودی گیرنده بیش از حد مجاز می‌شود.'
                };
              }

              from.money = fromBalance - amount;
              to.money = toBalance + amount;

              for (const id of ids) {
                const profile =
                  id === sender.accountId
                    ? from
                    : to;

                await client.query(
                  `UPDATE player_profiles
                   SET save_data = $2::jsonb,
                       updated_at = NOW()
                   WHERE account_id = $1`,
                  [id, JSON.stringify(profile)]
                );
              }

              await client.query('COMMIT');

              return {
                balance: from.money,
                recipientBalance: to.money
              };

            } catch (error) {
              await client.query('ROLLBACK');
              throw error;
            } finally {
              client.release();
            }
          }

          return withLocalQueue(() => {
            const from =
              localProfiles[sender.accountId] || {};

            const to =
              localProfiles[recipientId] || {};

            const fromBalance =
              toMoney(from.money) ?? 0;

            const toBalance =
              toMoney(to.money) ?? 0;

            if (amount > fromBalance) {
              return {
                error: 'موجودی کافی نیست.'
              };
            }

            if (toBalance > MAX_MONEY - amount) {
              return {
                error: 'موجودی گیرنده بیش از حد مجاز می‌شود.'
              };
            }

            from.money = fromBalance - amount;
            to.money = toBalance + amount;

            localProfiles[sender.accountId] = from;
            localProfiles[recipientId] = to;

            writeJsonAtomic(
              PROFILE_FILE,
              localProfiles
            );

            return {
              balance: from.money,
              recipientBalance: to.money
            };
          });
        }
      );

      if (resultData.error) {
        return fail(resultData.error);
      }

      socket.emit('transferResult', {
        ok: true,
        amount,
        recipientName: recipient.name,
        balance: resultData.balance
      });

      for (const [id, online] of players) {
        if (online.accountId === recipientId) {
          io.to(id).emit('walletUpdate', {
            balance: resultData.recipientBalance
          });
        }
      }

    } catch (error) {
      console.error('transfer failed:', error);

      fail('انتقال انجام نشد. دوباره تلاش کن.');
    }
  });

  // ارسال فهرست خانه‌ها
  socket.on('requestHouseLots', async () => {
    try {
      socket.emit('houseLots', await getHouseLots());
    } catch (error) {
      console.error('house list failed:', error);
      socket.emit('houseLots', []);
    }
  });

  // خرید خانه
  socket.on('buyHouse', async request => {
    const player = players.get(socket.id);

    if (!player?.accountId) return;

    const lotId = Number(request?.lotId);
    const houseType = String(request?.houseType || '');

    if (
      !Number.isInteger(lotId) ||
      lotId < 0 ||
      lotId >= MAX_HOUSE_LOTS ||
      !Object.prototype.hasOwnProperty.call(
        HOUSE_TYPES,
        houseType
      )
    ) {
      return emitHouseResult(socket, {
        ok: false,
        message: 'مدل خانه یا زمین معتبر نیست.'
      });
    }

    const price = HOUSE_TYPES[houseType];

    try {
      const result = await withAccountQueue(
        player.accountId,
        async () => {
          if (pool) {
            const client = await pool.connect();

            try {
              await client.query('BEGIN');

              const profileResult = await client.query(
                `SELECT save_data
                 FROM player_profiles
                 WHERE account_id = $1
                 FOR UPDATE`,
                [player.accountId]
              );

              if (!profileResult.rowCount) {
                throw new Error('profile_missing');
              }

              const profile =
                profileResult.rows[0].save_data || {};

              const balance =
                toMoney(profile.money) ?? 0;

              const lotResult = await client.query(
                `SELECT lot_id
                 FROM city_houses
                 WHERE lot_id = $1
                 FOR UPDATE`,
                [lotId]
              );

              if (lotResult.rowCount) {
                await client.query('ROLLBACK');

                return {
                  error: 'این زمین قبلاً خریداری شده است.'
                };
              }

              if (balance < price) {
                await client.query('ROLLBACK');

                return {
                  error: 'سکه کافی برای خرید این خانه نداری.'
                };
              }

              profile.money = balance - price;

              await client.query(
                `UPDATE player_profiles
                 SET save_data = $2::jsonb,
                     updated_at = NOW()
                 WHERE account_id = $1`,
                [
                  player.accountId,
                  JSON.stringify(profile)
                ]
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
                 VALUES($1, $2, $3, $4, $5::jsonb, NOW())`,
                [
                  lotId,
                  player.accountId,
                  player.name,
                  houseType,
                  JSON.stringify({ furniture: [] })
                ]
              );

              await client.query('COMMIT');

              return {
                balance: profile.money
              };

            } catch (error) {
              await client.query('ROLLBACK');
              throw error;
            } finally {
              client.release();
            }
          }

          return withLocalQueue(() => {
            if (localWorld.houses[String(lotId)]) {
              return {
                error: 'این زمین قبلاً خریداری شده است.'
              };
            }

            const profile =
              localProfiles[player.accountId] || {};

            const balance =
              toMoney(profile.money) ?? 0;

            if (balance < price) {
              return {
                error: 'سکه کافی برای خرید این خانه نداری.'
              };
            }

            profile.money = balance - price;

            localProfiles[player.accountId] = profile;

            localWorld.houses[String(lotId)] = {
              lotId,
              ownerAccountId: player.accountId,
              ownerName: player.name,
              houseType,
              houseData: { furniture: [] }
            };

            writeJsonAtomic(
              PROFILE_FILE,
              localProfiles
            );

            writeJsonAtomic(
              WORLD_FILE,
              localWorld
            );

            return {
              balance: profile.money
            };
          });
        }
      );

      if (result.error) {
        return emitHouseResult(socket, {
          ok: false,
          message: result.error
        });
      }

      emitHouseResult(socket, {
        ok: true,
        action: 'buy',
        lotId,
        balance: result.balance
      });

      io.emit('houseLots', await getHouseLots());

      socket.emit('walletBalance', {
        balance: result.balance
      });

    } catch (error) {
      console.error('buy house failed:', error);

      emitHouseResult(socket, {
        ok: false,
        message: 'خرید خانه انجام نشد؛ دوباره تلاش کن.'
      });
    }
  });

  // خرید وسایل خانه
  socket.on('buyHouseFurniture', async request => {
    const player = players.get(socket.id);

    if (!player?.accountId) return;

    const lotId = Number(request?.lotId);
    const itemId = String(request?.itemId || '');

    if (
      !Number.isInteger(lotId) ||
      lotId < 0 ||
      lotId >= MAX_HOUSE_LOTS ||
      !Object.prototype.hasOwnProperty.call(
        HOUSE_FURNITURE,
        itemId
      )
    ) {
      return emitHouseResult(socket, {
        ok: false,
        message: 'وسیله معتبر نیست.'
      });
    }

    const price = HOUSE_FURNITURE[itemId];

    try {
      const result = await withAccountQueue(
        player.accountId,
        async () => {
          if (pool) {
            const client = await pool.connect();

            try {
              await client.query('BEGIN');

              const profileResult = await client.query(
                `SELECT save_data
                 FROM player_profiles
                 WHERE account_id = $1
                 FOR UPDATE`,
                [player.accountId]
              );

              if (!profileResult.rowCount) {
                throw new Error('profile_missing');
              }

              const profile =
                profileResult.rows[0].save_data || {};

              const balance =
                toMoney(profile.money) ?? 0;

              const houseResult = await client.query(
                `SELECT owner_account_id, house_data
                 FROM city_houses
                 WHERE lot_id = $1
                 FOR UPDATE`,
                [lotId]
              );

              if (
                !houseResult.rowCount ||
                houseResult.rows[0].owner_account_id !==
                  player.accountId
              ) {
                await client.query('ROLLBACK');

                return {
                  error: 'فقط صاحب خانه می‌تواند وسایل بخرد.'
                };
              }

              const houseData =
                isObject(houseResult.rows[0].house_data)
                  ? houseResult.rows[0].house_data
                  : {};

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

                return {
                  error: 'سکه کافی نداری.'
                };
              }

              profile.money = balance - price;
              houseData.furniture.push(itemId);

              await client.query(
                `UPDATE player_profiles
                 SET save_data = $2::jsonb,
                     updated_at = NOW()
                 WHERE account_id = $1`,
                [
                  player.accountId,
                  JSON.stringify(profile)
                ]
              );

              await client.query(
                `UPDATE city_houses
                 SET house_data = $2::jsonb,
                     updated_at = NOW()
                 WHERE lot_id = $1`,
                [
                  lotId,
                  JSON.stringify(houseData)
                ]
              );

              await client.query('COMMIT');

              return {
                balance: profile.money
              };

            } catch (error) {
              await client.query('ROLLBACK');
              throw error;
            } finally {
              client.release();
            }
          }

          return withLocalQueue(() => {
            const house =
              localWorld.houses[String(lotId)];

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

            const balance =
              toMoney(profile.money) ?? 0;

            house.houseData =
              isObject(house.houseData)
                ? house.houseData
                : { furniture: [] };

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
              return {
                error: 'سکه کافی نداری.'
              };
            }

            profile.money = balance - price;
            house.houseData.furniture.push(itemId);

            localProfiles[player.accountId] = profile;
            localWorld.houses[String(lotId)] = house;

            writeJsonAtomic(
              PROFILE_FILE,
              localProfiles
            );

            writeJsonAtomic(
              WORLD_FILE,
              localWorld
            );

            return {
              balance: profile.money
            };
          });
        }
      );

      if (result.error) {
        return emitHouseResult(socket, {
          ok: false,
          message: result.error
        });
      }

      emitHouseResult(socket, {
        ok: true,
        action: 'furniture',
        lotId,
        itemId,
        balance: result.balance
      });

      io.emit('houseLots', await getHouseLots());

      socket.emit('walletBalance', {
        balance: result.balance
      });

    } catch (error) {
      console.error('buy furniture failed:', error);

      emitHouseResult(socket, {
        ok: false,
        message: 'خرید وسیله انجام نشد.'
      });
    }
  });

  // کد هدیه یلدا: ۲۰۰۰ سکه، فقط یک بار برای هر حساب
  socket.on('redeemGiftCode', async request => {
    const player = players.get(socket.id);

    if (!player?.accountId) return;

    const code = normalizeGiftCode(request?.code);

    const fail = message => {
      socket.emit('giftRedeemResult', {
        ok: false,
        message
      });
    };

    if (code !== YALDA_CODE) {
      return fail('کد هدیه معتبر نیست.');
    }

    try {
      const result = await withAccountQueue(
        player.accountId,
        async () => {
          if (pool) {
            const client = await pool.connect();

            try {
              await client.query('BEGIN');

              const profileResult = await client.query(
                `SELECT save_data
                 FROM player_profiles
                 WHERE account_id = $1
                 FOR UPDATE`,
                [player.accountId]
              );

              if (!profileResult.rowCount) {
                throw new Error('profile_missing');
              }

              const profile =
                profileResult.rows[0].save_data || {};

              const redemption = await client.query(
                `INSERT INTO gift_redemptions(
                   account_id, code, amount
                 )
                 VALUES($1, $2, $3)
                 ON CONFLICT(account_id, code)
                 DO NOTHING
                 RETURNING account_id`,
                [
                  player.accountId,
                  code,
                  YALDA_REWARD
                ]
              );

              if (!redemption.rowCount) {
                await client.query('ROLLBACK');

                return {
                  error: 'این کد را قبلاً استفاده کرده‌ای.'
                };
              }

              const balance =
                toMoney(profile.money) ?? 0;

              profile.money = Math.min(
                MAX_MONEY,
                balance + YALDA_REWARD
              );

              await client.query(
                `UPDATE player_profiles
                 SET save_data = $2::jsonb,
                     updated_at = NOW()
                 WHERE account_id = $1`,
                [
                  player.accountId,
                  JSON.stringify(profile)
                ]
              );

              await client.query('COMMIT');

              return {
                balance: profile.money
              };

            } catch (error) {
              await client.query('ROLLBACK');
              throw error;
            } finally {
              client.release();
            }
          }

          return withLocalQueue(() => {
            const used =
              Array.isArray(
                localWorld.giftRedemptions[player.accountId]
              )
                ? localWorld.giftRedemptions[player.accountId]
                : [];

            if (used.includes(code)) {
              return {
                error: 'این کد را قبلاً استفاده کرده‌ای.'
              };
            }

            const profile =
              localProfiles[player.accountId] || {};

            const balance =
              toMoney(profile.money) ?? 0;

            profile.money = Math.min(
              MAX_MONEY,
              balance + YALDA_REWARD
            );

            localProfiles[player.accountId] = profile;

            localWorld.giftRedemptions[player.accountId] = [
              ...used,
              code
            ];

            writeJsonAtomic(
              PROFILE_FILE,
              localProfiles
            );

            writeJsonAtomic(
              WORLD_FILE,
              localWorld
            );

            return {
              balance: profile.money
            };
          });
        }
      );

      if (result.error) {
        return fail(result.error);
      }

      socket.emit('giftRedeemResult', {
        ok: true,
        amount: YALDA_REWARD,
        balance: result.balance
      });

      socket.emit('walletBalance', {
        balance: result.balance
      });

    } catch (error) {
      console.error('gift redemption failed:', error);

      fail('ثبت کد هدیه انجام نشد؛ دوباره تلاش کن.');
    }
  });

  // دریافت تصویر بیلبورد
  socket.on('requestBillboardImage', async () => {
    try {
      socket.emit('billboardImage', {
        dataUrl: await getBillboardImage()
      });
    } catch (error) {
      console.error('requestBillboardImage failed:', error);

      socket.emit('billboardImage', {
        dataUrl: null
      });
    }
  });

  // ثبت تصویر بیلبورد توسط اپراتور
  socket.on('setBillboardImage', async payload => {
    if (!socket.data.isOperator) {
      return socket.emit('billboardImageResult', {
        ok: false,
        message: 'دسترسی اپراتور تأیید نشده است.'
      });
    }

    const dataUrl = parseImageDataUrl(payload?.dataUrl);

    if (!dataUrl) {
      return socket.emit('billboardImageResult', {
        ok: false,
        message: 'تصویر معتبر نیست یا حجم آن بیشتر از ۵ مگابایت است.'
      });
    }

    try {
      await setBillboardImage(dataUrl);

      io.emit('billboardImageUpdated', {
        dataUrl
      });

      socket.emit('billboardImageResult', {
        ok: true,
        message: 'تصویر بیلبورد برای همه بازیکنان ثبت شد.'
      });

    } catch (error) {
      console.error('set billboard failed:', error);

      socket.emit('billboardImageResult', {
        ok: false,
        message: 'ذخیره تصویر بیلبورد انجام نشد.'
      });
    }
  });

  // بازگرداندن تصویر پیش‌فرض بیلبورد
  socket.on('resetBillboardImage', async () => {
    if (!socket.data.isOperator) {
      return socket.emit('billboardImageResult', {
        ok: false,
        message: 'دسترسی اپراتور تأیید نشده است.'
      });
    }

    try {
      await deleteBillboardImage();

      io.emit('billboardImageUpdated', {
        dataUrl: null
      });

      socket.emit('billboardImageResult', {
        ok: true,
        message: 'تصویر پیش‌فرض بیلبورد فعال شد.'
      });

    } catch (error) {
      console.error('reset billboard failed:', error);

      socket.emit('billboardImageResult', {
        ok: false,
        message: 'بازگردانی تصویر انجام نشد.'
      });
    }
  });

  // پینگ
  socket.on('pingCheck', callback => {
    if (typeof callback === 'function') {
      callback({ serverTime: Date.now() });
    }
  });

  // حرکت بازیکنان
  socket.on('move', position => {
    const player = players.get(socket.id);

    if (!player || !isObject(position)) return;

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

  // چت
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

  // خروج بازیکن
  socket.on('disconnect', () => {
    const player = players.get(socket.id);

    if (player) {
      players.delete(socket.id);

      if (
        accountSockets.get(player.accountId) === socket.id
      ) {
        accountSockets.delete(player.accountId);
      }

      io.emit('playerLeft', socket.id);
      broadcastWalletPlayers();
    }
  });
});

// شروع سرور
(async () => {
  await initializeDatabase();

  server.listen(PORT, '0.0.0.0', () => {
    console.log(
      `WOLF CITY ${SERVER_ID} started on port ${PORT}; ` +
      `capacity=${CAPACITY}; persistentStorage=${!!pool}`
    );
  });
})().catch(error => {
  console.error('Server startup failed:', error);
  process.exit(1);
});

process.on('unhandledRejection', error => {
  console.error('Unhandled promise rejection:', error);
});

process.on('uncaughtException', error => {
  console.error('Uncaught exception:', error);
  process.exit(1);
});
