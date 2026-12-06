import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { createRequire } from 'node:module';

const require = createRequire(import.meta.url);
const { Memory } = require('../dist/src/database/Memory.js');
const { Local } = require('../dist/src/database/Local.js');
const { Redis } = require('../dist/src/database/Redis.js');
const { DatabaseManager } = require('../dist/src/managers/DatabaseManager.js');
const { Node } = require('../dist/src/entities/Node.js');
const { Player } = require('../dist/src/entities/Player.js');
const { Manager } = require('../dist/src/core/Manager.js');
const { serializeTrackForStorage } = require('../dist/src/Util.js');

function createMockManager(dbConfig) {
  const debugLogs = [];
  const manager = {
    options: { database: dbConfig },
    emit(event, ...args) {
      if (event === 'debug') debugLogs.push(args.join(' '));
    },
    debugLogs,
  };
  return manager;
}

function createMockRedisClient({ keyPrefix = '', pingDelayMs = 0, pingError = null, scanPageSize = 0 } = {}) {
  const store = new Map(); // fullKey -> Map<field, string>
  const calls = [];
  let quitCount = 0;
  let disconnectCount = 0;

  const fullKey = (k) => `${keyPrefix}${k}`;

  const client = {
    options: keyPrefix ? { keyPrefix } : undefined,
    on() {},
    async ping() {
      calls.push(['ping']);
      if (pingDelayMs > 0) {
        await new Promise((r) => setTimeout(r, pingDelayMs));
      }
      if (pingError) throw pingError;
      return 'PONG';
    },
    async quit() {
      quitCount++;
      calls.push(['quit']);
      return 'OK';
    },
    disconnect() {
      disconnectCount++;
      calls.push(['disconnect']);
    },
    async hget(key, field) {
      calls.push(['hget', key, field]);
      return store.get(fullKey(key))?.get(field) ?? null;
    },
    async hgetall(key) {
      calls.push(['hgetall', key]);
      const bucket = store.get(fullKey(key));
      if (!bucket) return {};
      return Object.fromEntries(bucket.entries());
    },
    async hset(key, ...args) {
      calls.push(['hset', key, ...args]);
      const fk = fullKey(key);
      let bucket = store.get(fk);
      if (!bucket) {
        bucket = new Map();
        store.set(fk, bucket);
      }
      let added = 0;
      for (let i = 0; i < args.length; i += 2) {
        const field = String(args[i]);
        const val = String(args[i + 1]);
        if (!bucket.has(field)) added++;
        bucket.set(field, val);
      }
      return added;
    },
    async hdel(key, ...fields) {
      calls.push(['hdel', key, ...fields]);
      const bucket = store.get(fullKey(key));
      if (!bucket) return 0;
      let removed = 0;
      for (const f of fields) {
        if (bucket.delete(f)) removed++;
      }
      if (bucket.size === 0) store.delete(fullKey(key));
      return removed;
    },
    async hlen(key) {
      calls.push(['hlen', key]);
      return store.get(fullKey(key))?.size ?? 0;
    },
    async del(...keys) {
      calls.push(['del', ...keys]);
      let deleted = 0;
      for (const k of keys) {
        if (store.delete(fullKey(k))) deleted++;
      }
      return deleted;
    },
    async scan(cursor, ...args) {
      calls.push(['scan', cursor, ...args]);
      const matchIdx = args.indexOf('MATCH');
      const pattern = matchIdx !== -1 ? String(args[matchIdx + 1]) : '*';
      const escaped = pattern
        .split('*')
        .map((p) => p.replace(/[.*+?^${}()|[\]\\]/g, '\\$&'))
        .join('.*');
      const regex = new RegExp(`^${escaped}$`);
      const matched = Array.from(store.keys()).filter((k) => regex.test(k));
      if (scanPageSize > 0 && matched.length > 0) {
        const offset = Number(cursor) || 0;
        const page = matched.slice(offset, offset + scanPageSize);
        const nextOffset = offset + scanPageSize;
        const nextCursor = nextOffset < matched.length ? String(nextOffset) : '0';
        return [nextCursor, page];
      }
      return ['0', matched];
    },
    _store: store,
    _calls: calls,
    _getQuitCount: () => quitCount,
    _getDisconnectCount: () => disconnectCount,
  };

  return client;
}

async function runContractSuite(name, createProvider) {
  test(`${name}: basic CRUD, nested paths, keys(), remove(), clear()`, async () => {
    const { provider, cleanup } = await createProvider();
    try {
      await provider.set('players.g1.volume', 80);
      await provider.set('players.g1.paused', false);
      await provider.set('players.g1.current.position', 12345);

      assert.equal(await provider.get('players.g1.volume'), 80);
      assert.equal(await provider.get('players.g1.paused'), false);
      assert.equal(await provider.get('players.g1.current.position'), 12345);
      assert.equal(await provider.has('players.g1.volume'), true);
      assert.equal(await provider.has('players.g1.missing'), false);

      const keys = await provider.keys('players.g1.*');
      assert.ok(keys.includes('players.g1.volume'));
      assert.ok(keys.includes('players.g1.paused'));
      assert.ok(keys.includes('players.g1.current.position'));

      assert.equal(await provider.remove('players.g1.nonexistent'), false);
      assert.equal(await provider.remove('players.g1.volume'), true);
      assert.equal(await provider.get('players.g1.volume'), undefined);

      await provider.clear();
      assert.deepEqual(await provider.keys('*'), []);
    } finally {
      await provider.shutdown();
      if (cleanup) await cleanup();
    }
  });
}

await runContractSuite('Memory', async () => {
  const provider = new Memory();
  await provider.init(createMockManager({ type: 'memory' }));
  return { provider };
});

await runContractSuite('Local', async () => {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'moonlink-local-test-'));
  const provider = new Local();
  await provider.init(createMockManager({ type: 'local' }), { path: tmpDir });
  return {
    provider,
    cleanup: async () => fs.rmSync(tmpDir, { recursive: true, force: true }),
  };
});

await runContractSuite('Redis (mock)', async () => {
  const client = createMockRedisClient();
  const provider = new Redis();
  await provider.init(createMockManager({ type: 'redis' }), { client });
  return { provider };
});

test('Redis: current.position does not HGET/HSET queue field', async () => {
  const client = createMockRedisClient();
  const redis = new Redis();
  await redis.init(createMockManager({ type: 'redis' }), { client });

  await redis.set('players.g1.queue', [{ title: 'Track 1' }, { title: 'Track 2' }]);
  await redis.set('players.g1.current', { title: 'Now Playing', position: 0 });

  client._calls.length = 0;

  await redis.set('players.g1.current.position', 5000);

  const hgetQueue = client._calls.filter((c) => c[0] === 'hget' && c[2] === 'queue');
  const hsetQueue = client._calls.filter((c) => c[0] === 'hset' && c.includes('queue'));
  assert.equal(hgetQueue.length, 0);
  assert.equal(hsetQueue.length, 0);

  assert.equal(await redis.get('players.g1.current.position'), 5000);
  await redis.shutdown();
});

test('Redis: microtask coalescing merges 8 writes and 100-write loop into 1 HSET', async () => {
  const client = createMockRedisClient();
  const redis = new Redis();
  await redis.init(createMockManager({ type: 'redis' }), { client });

  client._calls.length = 0;
  await Promise.all([
    redis.set('players.g1.guildId', 'g1'),
    redis.set('players.g1.voiceChannelId', 'vc1'),
    redis.set('players.g1.textChannelId', 'tc1'),
    redis.set('players.g1.volume', 100),
    redis.set('players.g1.loop', 'off'),
    redis.set('players.g1.playing', false),
    redis.set('players.g1.paused', false),
    redis.set('players.g1.autoPlay', false),
  ]);

  let hsetCalls = client._calls.filter((c) => c[0] === 'hset');
  assert.equal(hsetCalls.length, 1);

  client._calls.length = 0;
  const loopWrites = [];
  for (let i = 0; i < 100; i++) {
    loopWrites.push(redis.set(`players.g2.field${i % 10}`, i));
  }
  await Promise.all(loopWrites);

  hsetCalls = client._calls.filter((c) => c[0] === 'hset');
  assert.equal(hsetCalls.length, 1);
  assert.equal(await redis.get('players.g2.field9'), 99);
  await redis.shutdown();
});

test('Redis: external client.options.keyPrefix + SCAN narrowing + permanent storage', async () => {
  const client = createMockRedisClient({ keyPrefix: 'ext:' });
  const redis = new Redis();
  await redis.init(createMockManager({ type: 'redis' }), {
    client,
    keyPrefix: 'ml',
  });

  await redis.set('players.g1.volume', 90);
  await redis.set('nodes.n1.sessionId', 'abc');

  assert.equal(client._calls.some((c) => c[0] === 'expire'), false);

  client._calls.length = 0;
  const playerKeys = await redis.keys('players.g1.*');
  assert.deepEqual(playerKeys, ['players.g1.volume']);

  const scanCall = client._calls.find((c) => c[0] === 'scan');
  assert.ok(scanCall);
  assert.equal(scanCall[scanCall.indexOf('MATCH') + 1], 'ext:ml:players.g1*');

  await redis.shutdown();
  assert.equal(client._getQuitCount(), 0); // external client is not quit by default
});

test('Redis: init() timeout & double-init idempotency', async () => {
  const slowClient = createMockRedisClient({ pingDelayMs: 100 });
  const redis = new Redis();
  await assert.rejects(
    () => redis.init(createMockManager({ type: 'redis' }), { client: slowClient, connectTimeout: 10 }),
    /timed out/
  );

  const okClient = createMockRedisClient();
  await redis.init(createMockManager({ type: 'redis' }), { client: okClient });
  await redis.init(createMockManager({ type: 'redis' }), { client: okClient });
  assert.equal(okClient._calls.filter((c) => c[0] === 'ping').length, 1);
  await redis.shutdown();
});

test('DatabaseManager: integrates redis provider and defaults to local like Manager', async () => {
  const client = createMockRedisClient();
  const manager = createMockManager({ type: 'redis', options: { client } });
  const db = new DatabaseManager(manager);
  await db.initialize();
  await db.set('nodes.main.sessionId', 'sess-1');
  assert.equal(await db.get('nodes.main.sessionId'), 'sess-1');
  await db.shutdown();

  const defaultDb = new DatabaseManager({ options: {}, emit() {} });
  assert.ok(defaultDb.provider instanceof Local);

  const memoryDb = new DatabaseManager(createMockManager({ type: 'memory' }));
  assert.ok(memoryDb.provider instanceof Memory);
});

test('Redis: set -> remove serialization and clear() barrier', async () => {
  const client = createMockRedisClient();
  const origDel = client.del.bind(client);
  let releaseDel;
  client.del = async (...keys) => {
    if (releaseDel) {
      await new Promise((r) => {
        const prev = releaseDel;
        releaseDel = () => {
          prev();
          r();
        };
      });
    }
    return origDel(...keys);
  };

  const redis = new Redis();
  await redis.init(createMockManager({ type: 'redis' }), { client });
  await redis.set('players.g1.volume', 50);

  // Start clear() and block its del()
  let unblockClear;
  releaseDel = () => {};
  const clearPromise = redis.clear();
  const setDuringClear = redis.set('players.g1.volume', 99);

  // Let clear() finish
  await new Promise((r) => setTimeout(r, 10));
  releaseDel();
  releaseDel = null;
  await Promise.all([clearPromise, setDuringClear]);

  // setDuringClear must have run AFTER clear(), so volume=99 survives
  assert.equal(await redis.get('players.g1.volume'), 99);
  await redis.shutdown();
});

test('Redis: batch error propagates to all callers in the same batch', async () => {
  const client = createMockRedisClient();
  client.hset = async () => {
    throw new Error('Redis write failed');
  };
  const redis = new Redis();
  await redis.init(createMockManager({ type: 'redis' }), { client });

  const p1 = redis.set('players.g1.a', 1);
  const p2 = redis.set('players.g1.b', 2);

  await assert.rejects(p1, /Redis write failed/);
  await assert.rejects(p2, /Redis write failed/);
  await redis.shutdown();
});

test('Redis: set -> get -> set in same tick and two >=4-segment writes to same field', async () => {
  const client = createMockRedisClient();
  const redis = new Redis();
  await redis.init(createMockManager({ type: 'redis' }), { client });

  await redis.set('players.g1.current', { encoded: 'abc', position: 0 });
  const pSet1 = redis.set('players.g1.current.position', 1234);
  const pSet2 = redis.set('players.g1.current.duration', 5678);
  const pGet = redis.get('players.g1.current');
  const pSet3 = redis.set('players.g1.current.position', 9999);

  await Promise.all([pSet1, pSet2, pGet, pSet3]);
  assert.deepEqual(await pGet, { encoded: 'abc', position: 1234, duration: 5678 });
  assert.equal(await redis.get('players.g1.current.position'), 9999);
  await redis.shutdown();
});

test('Redis: set(..., undefined) on non-existent key does not create phantom {}', async () => {
  const client = createMockRedisClient();
  const redis = new Redis();
  await redis.init(createMockManager({ type: 'redis' }), { client });

  await redis.set('players.g1.loopCount', undefined);
  await redis.set('players.g1.current.position', undefined);

  assert.equal(await redis.has('players.g1'), false);
  assert.deepEqual(await redis.keys('*'), []);
  await redis.shutdown();
});

test('Redis: remove() last sub-field preserves {} and concurrent init() is deduplicated', async () => {
  const client = createMockRedisClient({ pingDelayMs: 15 });
  const redis = new Redis();

  await Promise.all([
    redis.init(createMockManager({ type: 'redis' }), { client }),
    redis.init(createMockManager({ type: 'redis' }), { client }),
  ]);
  assert.equal(client._calls.filter((c) => c[0] === 'ping').length, 1);

  await redis.set('players.g1.volume', 80);
  assert.equal(await redis.remove('players.g1.volume'), true);
  assert.deepEqual(await redis.get('players.g1'), {});
  await redis.shutdown();
});

test('Redis: shutdown() is shared across concurrent callers, rejects new ops, and Player#updateData catches DB errors', async () => {
  const client = createMockRedisClient();
  let quitResolved = false;
  const origQuit = client.quit.bind(client);
  client.quit = async () => {
    await new Promise((r) => setTimeout(r, 15));
    quitResolved = true;
    return origQuit();
  };

  const redis = new Redis();
  const manager = createMockManager({ type: 'redis', options: { client } });
  await redis.init(manager, { client, quitOnShutdown: true });

  const s1 = redis.shutdown();
  const s2 = redis.shutdown();
  await Promise.all([s1, s2]);
  assert.equal(quitResolved, true);
  assert.equal(client._getQuitCount(), 1);

  await assert.rejects(() => redis.set('players.g1.volume', 50), /not initialized|shutting down/);

  await Player.prototype.updateData.call(
    { guildId: 'g1', manager: { database: redis, emit: manager.emit.bind(manager) } },
    'volume',
    50
  );
  assert.ok(manager.debugLogs.some((msg) => msg.includes('Failed to update database at players.g1.volume')));
});

test('Redis: same-tick key overwrite preserves chronological order and 2-seg + 4-seg merge', async () => {
  const client = createMockRedisClient();
  const redis = new Redis();
  await redis.init(createMockManager({ type: 'redis' }), { client });

  // Same key written before and after parent write in one tick
  const p1 = redis.set('players.g1.current.position', 100);
  const p2 = redis.set('players.g1.current', { encoded: 'x', position: 0 });
  const p3 = redis.set('players.g1.current.position', 200);
  await Promise.all([p1, p2, p3]);
  assert.deepEqual(await redis.get('players.g1.current'), { encoded: 'x', position: 200 });

  // 2-seg bucket replace + 4-seg update in one tick preserves nested fields
  const b1 = redis.set('players.g2', { volume: 80, current: { encoded: 'y', position: 100 } });
  const b2 = redis.set('players.g2.current.duration', 5000);
  await Promise.all([b1, b2]);
  assert.deepEqual(await redis.get('players.g2'), {
    volume: 80,
    current: { encoded: 'y', position: 100, duration: 5000 },
  });

  // 3-seg / 4-seg plain-object writes in one tick must not mutate caller objects
  const callerCurrent = { encoded: 'z', position: 0, meta: { source: 'yt' } };
  const callerMeta = { source: 'sc' };
  await Promise.all([
    redis.set('players.g3.current', callerCurrent),
    redis.set('players.g3.current.position', 250),
    redis.set('players.g3.current.meta', callerMeta),
    redis.set('players.g3.current.meta.source', 'sp'),
  ]);
  assert.equal(callerCurrent.position, 0);
  assert.equal(callerMeta.source, 'sc');
  assert.deepEqual(await redis.get('players.g3.current'), {
    encoded: 'z',
    position: 250,
    meta: { source: 'sp' },
  });

  await redis.shutdown();
});

test('Redis: primitive root -> sub-field -> remove last sub-field yields {} and rejects non-JSON values', async () => {
  const client = createMockRedisClient();
  const redis = new Redis();
  await redis.init(createMockManager({ type: 'redis' }), { client });

  await redis.set('players.g1', 'hello');
  await redis.set('players.g1.volume', 80);
  assert.equal(await redis.remove('players.g1.volume'), true);
  assert.deepEqual(await redis.get('players.g1'), {});

  await assert.rejects(() => redis.set('players.g1.bad', () => {}), /not JSON-serializable/);
  await redis.set('players.g1.good', 42);
  assert.equal(await redis.get('players.g1.good'), 42);

  await redis.shutdown();
});

test('Redis: 1-segment + multi-segment keys() fallback and failed init cleanup', async () => {
  const slowClient = createMockRedisClient({ pingDelayMs: 50 });
  const redis = new Redis();
  await assert.rejects(
    () => redis.init(createMockManager({ type: 'redis' }), { client: slowClient, connectTimeout: 5 }),
    /timed out/
  );

  const okClient = createMockRedisClient();
  await redis.init(createMockManager({ type: 'redis', options: { client: okClient } }));
  await redis.set('players', { g1: { volume: 70 } });
  assert.deepEqual(await redis.keys('players.g1.*'), ['players.g1.volume']);

  // Concurrent clear() calls + post-clear writes do not deadlock
  const c1 = redis.clear();
  const w1 = redis.set('players.g2.volume', 55);
  const c2 = redis.clear();
  const w2 = redis.set('players.g3.volume', 88);
  await Promise.all([c1, w1, c2, w2]);
  assert.equal(await redis.get('players.g2.volume'), undefined);
  assert.equal(await redis.get('players.g3.volume'), 88);

  await redis.shutdown();
});

test('Redis: SCAN handles multi-cursor pagination across buckets', async () => {
  const client = createMockRedisClient({ scanPageSize: 1 });
  const redis = new Redis();
  await redis.init(createMockManager({ type: 'redis' }), { client });

  await Promise.all([
    redis.set('players.g1.volume', 10),
    redis.set('players.g2.volume', 20),
    redis.set('players.g3.volume', 30),
  ]);

  client._calls.length = 0;
  const keys = (await redis.keys('players.*')).sort();
  assert.deepEqual(keys, ['players.g1.volume', 'players.g2.volume', 'players.g3.volume']);

  const scanCalls = client._calls.filter((c) => c[0] === 'scan');
  assert.equal(scanCalls.length, 3);

  await redis.clear();
  assert.deepEqual(await redis.keys('*'), []);
  await redis.shutdown();
});

test('Node: _resumePlayers handles rest.getPlayers() and database.get() errors without throwing', async () => {
  const manager1 = createMockManager({ type: 'memory' });
  await Node.prototype._resumePlayers.call({
    recoveryInProgress: false,
    identifier: 'node-1',
    uuid: 'uuid-1',
    manager: manager1,
    rest: {
      async getPlayers() {
        throw new Error('Lavalink REST down');
      },
    },
  });
  assert.ok(manager1.debugLogs.some((msg) => msg.includes('Failed to fetch players for resume')));

  const manager2 = createMockManager({ type: 'memory' });
  manager2.players = { get: () => undefined };
  manager2.database = {
    async get() {
      throw new Error('Redis read timeout');
    },
  };
  await Node.prototype._resumePlayers.call({
    recoveryInProgress: false,
    identifier: 'node-2',
    uuid: 'uuid-2',
    manager: manager2,
    rest: {
      async getPlayers() {
        return [{ guildId: 'g1', volume: 100, paused: false, state: { position: 0 } }];
      },
    },
  });
  assert.ok(manager2.debugLogs.some((msg) => msg.includes('Failed to read stored data for player g1')));
});

test('Node: handleQueueEnd persists current=null, playing=false, paused=false in 1 HSET', async () => {
  const client = createMockRedisClient();
  const redis = new Redis();
  const manager = createMockManager({ type: 'redis', options: { client } });
  await redis.init(manager, { client });

  await Promise.all([
    redis.set('players.g1.current', { encoded: 'track-a', position: 12000 }),
    redis.set('players.g1.playing', true),
    redis.set('players.g1.paused', true),
  ]);

  client._calls.length = 0;

  const mockPlayer = {
    guildId: 'g1',
    current: { title: 'Track A' },
    playing: true,
    paused: true,
    autoLeave: false,
    manager: { database: redis, emit: manager.emit.bind(manager) },
    updateData: Player.prototype.updateData,
  };

  await Node.prototype.handleQueueEnd.call({ manager }, mockPlayer, { title: 'Track A' });

  // Wait for microtask coalescing flush to complete
  await new Promise((r) => setTimeout(r, 0));

  const hsetCalls = client._calls.filter((c) => c[0] === 'hset');
  assert.equal(hsetCalls.length, 1);
  assert.equal(await redis.get('players.g1.current'), null);
  assert.equal(await redis.get('players.g1.playing'), false);
  assert.equal(await redis.get('players.g1.paused'), false);
  await redis.shutdown();
});

test('Redis: isolates default prefix by manager.clientId and allows explicit keyPrefix override', async () => {
  const client = createMockRedisClient();
  const r1 = new Redis();
  const r2 = new Redis();
  const rOverride = new Redis();

  const m1 = { ...createMockManager({ type: 'redis' }), clientId: '111111111111111111' };
  const m2 = { ...createMockManager({ type: 'redis' }), clientId: '222222222222222222' };

  await r1.init(m1, { client });
  await r2.init(m2, { client });
  await rOverride.init(m1, { client, keyPrefix: 'custom:' });

  await r1.set('nodes.n1.sessionId', 'sess-1');
  await r2.set('nodes.n1.sessionId', 'sess-2');
  await rOverride.set('nodes.n1.sessionId', 'sess-custom');

  assert.equal(await r1.get('nodes.n1.sessionId'), 'sess-1');
  assert.equal(await r2.get('nodes.n1.sessionId'), 'sess-2');
  assert.equal(await rOverride.get('nodes.n1.sessionId'), 'sess-custom');
  assert.ok(client._store.has('moonlink:111111111111111111:nodes.n1'));
  assert.ok(client._store.has('moonlink:222222222222222222:nodes.n1'));
  assert.ok(client._store.has('custom:nodes.n1'));

  await Promise.all([r1.shutdown(), r2.shutdown(), rOverride.shutdown()]);
});

test('Redis: keys() seals open microtask batch before subsequent same-tick set()', async () => {
  const client = createMockRedisClient();
  const redis = new Redis();
  await redis.init(createMockManager({ type: 'redis' }), { client });

  const p1 = redis.set('players.g1.volume', 50);
  const pKeys = redis.keys('players.g1.*');
  const p2 = redis.set('players.g1.paused', true);

  const [_, keysResult] = await Promise.all([p1, pKeys, p2]);
  assert.deepEqual(keysResult, ['players.g1.volume']);
  assert.equal(client._calls.filter((c) => c[0] === 'hset').length, 2);
  assert.equal(await redis.get('players.g1.paused'), true);

  await redis.shutdown();
});

test('Redis: 4-segment undefined on primitive field preserves primitive and does not cancel 3-segment delete', async () => {
  const client = createMockRedisClient();
  const redis = new Redis();
  await redis.init(createMockManager({ type: 'redis' }), { client });

  await redis.set('players.g1.meta', 'primitive');
  await redis.set('players.g1.meta.sub', undefined);
  assert.equal(await redis.get('players.g1.meta'), 'primitive');

  await redis.set('players.g1.other', 'val');
  await Promise.all([
    redis.set('players.g1.other', undefined),
    redis.set('players.g1.other.sub', undefined),
  ]);
  assert.equal(await redis.get('players.g1.other'), undefined);

  await redis.shutdown();
});

test('Manager#shutdown(): clears idleCheckInterval, shuts down database, and is idempotent', async () => {
  const manager = new Manager({
    nodes: [{ host: 'localhost', port: 2333, password: 'youshallnotpass' }],
  });
  await manager.shutdown(); // safe before init()

  const client = createMockRedisClient();
  const db = new DatabaseManager({
    options: { database: { type: 'redis', options: { client, quitOnShutdown: true } } },
    emit() {},
  });
  await db.initialize();
  manager.database = db;
  manager.initialized = true;
  manager.idleCheckInterval = setInterval(() => {}, 60000);

  await manager.shutdown();
  assert.equal(manager.initialized, false);
  assert.equal(manager.idleCheckInterval, undefined);
  assert.equal(client._getQuitCount(), 1);

  await manager.shutdown();
  assert.equal(client._getQuitCount(), 1);
});

test('serializeTrackForStorage: preserves JSON requester and falls back safely on circular/BigInt requester', async () => {
  const client = createMockRedisClient();
  const redis = new Redis();
  await redis.init(createMockManager({ type: 'redis' }), { client });

  const plain = serializeTrackForStorage({ encoded: 'e1', requester: { id: '1', name: 'Bob' } });
  assert.deepEqual(plain, { encoded: 'e1', requester: { id: '1', name: 'Bob' } });

  const circular = { id: '123', username: 'alice' };
  circular.self = circular;
  const fromCircular = serializeTrackForStorage({ encoded: 'e2', requester: circular });
  assert.deepEqual(fromCircular, { encoded: 'e2', requester: { id: '123', username: 'alice' } });

  const withBigInt = serializeTrackForStorage({ encoded: 'e3', requester: { id: '456', bits: 1n } });
  assert.deepEqual(withBigInt, { encoded: 'e3', requester: { id: '456' } });

  const pureBigInt = serializeTrackForStorage({ encoded: 'e4', requester: 99n });
  assert.deepEqual(pureBigInt, { encoded: 'e4', requester: undefined });

  await redis.set('players.g1.queue', [plain, fromCircular, withBigInt, pureBigInt]);
  const stored = await redis.get('players.g1.queue');
  assert.equal(stored.length, 4);
  assert.deepEqual(stored[1].requester, { id: '123', username: 'alice' });

  await redis.shutdown();
});

test('Player#play(): reverts playing, paused, current, and queue in database when sendPlayerUpdate fails', async () => {
  const client = createMockRedisClient();
  const manager = new Manager({
    nodes: [{ host: 'localhost', port: 2333, password: 'youshallnotpass' }],
    options: { database: { type: 'redis', options: { client } } },
  });
  const db = new DatabaseManager(manager);
  await db.initialize();
  manager.database = db;

  const node = { identifier: 'main', isNodeLink: false, updateRecommendations: async () => {} };
  const player = new Player(manager, node, {
    guildId: '123456789012345678',
    voiceChannelId: '223456789012345678',
  });
  player.voice.sessionId = 'sess-1';
  player.voice.endpoint = 'localhost:443';
  player.sendPlayerUpdate = async () => {
    throw new Error('Lavalink REST 500');
  };

  try {
    // Case 1: no previousTrack (previousTrack = null)
    const ok1 = await player.play({ encoded: 'track-fail-1', title: 'Track 1', info: {} });
    assert.equal(ok1, false);
    assert.equal(player.playing, false);
    assert.equal(player.paused, false);
    assert.equal(player.current, null);
    assert.equal(player.queue.size, 1);
    assert.equal(await db.get(`players.${player.guildId}.playing`), false);
    assert.equal(await db.get(`players.${player.guildId}.paused`), false);
    assert.equal(await db.get(`players.${player.guildId}.current`), null);
    assert.deepEqual(await db.get(`players.${player.guildId}.queue`), [{ encoded: 'track-fail-1' }]);

    // Case 2: had an active previousTrack and paused=true
    player.queue.clear();
    player.playing = true;
    player.paused = true;
    player.current = { encoded: 'prev-track', title: 'Prev', requester: { id: 'u1' } };
    const ok2 = await player.play({ encoded: 'track-fail-2', title: 'Track 2', info: {} });
    assert.equal(ok2, false);
    assert.equal(player.playing, true);
    assert.equal(player.paused, true);
    assert.equal(player.current.encoded, 'prev-track');
    assert.equal(await db.get(`players.${player.guildId}.playing`), true);
    assert.equal(await db.get(`players.${player.guildId}.paused`), true);
    assert.deepEqual(await db.get(`players.${player.guildId}.current`), { encoded: 'prev-track', requester: { id: 'u1' } });
  } finally {
    player.stopHealthCheck();
    await db.shutdown();
  }
});

test('Redis: batch 2-seg delete + 3-seg set clears old fields, 2-seg + 3-seg uses 1 HSET, and retry init deduplicates error listener', async () => {
  const client = createMockRedisClient();
  let errorListeners = 0;
  client.on = (ev) => {
    if (ev === 'error') errorListeners++;
  };

  // First init fails on ping, second succeeds on same external client
  const origPing = client.ping.bind(client);
  let failOnce = true;
  client.ping = async () => {
    if (failOnce) {
      failOnce = false;
      throw new Error('temporary ping error');
    }
    return origPing();
  };

  const redis = new Redis();
  await assert.rejects(() => redis.init(createMockManager({ type: 'redis' }), { client }), /temporary ping error/);
  await redis.init(createMockManager({ type: 'redis' }), { client });
  assert.equal(errorListeners, 1);

  // 2-seg delete + 3-seg set in same tick must delete stale fields like `paused`
  await Promise.all([redis.set('players.g1.paused', true), redis.set('players.g1.volume', 50)]);
  await Promise.all([redis.set('players.g1', undefined), redis.set('players.g1.volume', 90)]);
  assert.deepEqual(await redis.get('players.g1'), { volume: 90 });

  // 2-seg delete + 4-seg undefined no-op must keep bucket deleted
  await Promise.all([
    redis.set('players.g1', undefined),
    redis.set('players.g1.current.position', undefined),
  ]);
  assert.equal(await redis.has('players.g1'), false);

  // 2-seg replace + 3-seg write in same tick merges into 1 HSET
  client._calls.length = 0;
  await Promise.all([
    redis.set('players.g2', { volume: 80 }),
    redis.set('players.g2.paused', true),
  ]);
  assert.equal(client._calls.filter((c) => c[0] === 'hset').length, 1);
  assert.deepEqual(await redis.get('players.g2'), { volume: 80, paused: true });

  await redis.shutdown();
});

test('Node: playerUpdate skips current.position DB write when position is unchanged', async () => {
  const client = createMockRedisClient();
  const manager = new Manager({
    nodes: [{ host: 'localhost', port: 2333, password: 'youshallnotpass' }],
    options: { database: { type: 'redis', options: { client } } },
  });
  const db = new DatabaseManager(manager);
  await db.initialize();
  manager.database = db;

  const node = { identifier: 'main', isNodeLink: false, updateRecommendations: async () => {} };
  const player = new Player(manager, node, {
    guildId: '123456789012345678',
    voiceChannelId: '223456789012345678',
  });
  player.current = { encoded: 'e1', position: 5000, time: 0 };
  manager.players.players.set(player.guildId, player);
  await db.set(`players.${player.guildId}.current`, { encoded: 'e1', position: 5000 });

  try {
    client._calls.length = 0;

    // Unchanged position (e.g. paused player) must not trigger DB reads/writes
    await Node.prototype.message.call(
      { identifier: 'main', manager },
      {
        data: JSON.stringify({
          op: 'playerUpdate',
          guildId: player.guildId,
          state: { connected: true, position: 5000, ping: 20, time: 100 },
        }),
      }
    );
    await new Promise((r) => setTimeout(r, 0));
    assert.equal(client._calls.length, 0);

    // Changed position must persist to DB
    await Node.prototype.message.call(
      { identifier: 'main', manager },
      {
        data: JSON.stringify({
          op: 'playerUpdate',
          guildId: player.guildId,
          state: { connected: true, position: 8000, ping: 20, time: 200 },
        }),
      }
    );
    await new Promise((r) => setTimeout(r, 0));
    assert.equal(await db.get(`players.${player.guildId}.current.position`), 8000);
  } finally {
    player.stopHealthCheck();
    await db.shutdown();
  }
});

test('Redis: uses atomic multi() when available, skips JSON.parse on arrays/primitives in keys(), and skips quit when status=end', async () => {
  const client = createMockRedisClient();
  let multiExecCount = 0;
  client.multi = () => {
    const ops = [];
    const chain = {
      del(...keys) {
        ops.push(() => client.del(...keys));
        return chain;
      },
      hset(key, ...args) {
        ops.push(() => client.hset(key, ...args));
        return chain;
      },
      async exec() {
        multiExecCount++;
        const results = [];
        for (const op of ops) {
          results.push([null, await op()]);
        }
        return results;
      },
    };
    return chain;
  };

  const redis = new Redis();
  await redis.init(createMockManager({ type: 'redis' }), { client, quitOnShutdown: true });

  await redis.set('players.g1', { volume: 80, queue: [{ encoded: 't1' }], empty: {} });
  assert.equal(multiExecCount, 1);
  assert.deepEqual(await redis.get('players.g1'), { volume: 80, queue: [{ encoded: 't1' }], empty: {} });

  // Inject intentionally malformed JSON on an array-like prefix? Better: verify keys() works on arrays/objects/{}
  await redis.set('players.g2', {});
  const keys = (await redis.keys('players.*')).sort();
  assert.deepEqual(keys, ['players.g1.queue', 'players.g1.volume']);

  // status === 'end' should skip client.quit()
  client.status = 'end';
  await redis.shutdown();
  assert.equal(client._getQuitCount(), 0);
});

test(
  'Redis (live REDIS_URL): CRUD, nested updates, SCAN, and shutdown',
  { skip: !process.env.REDIS_URL },
  async () => {
    const prefix = `moonlink_test_${Date.now()}`;
    const redis = new Redis();
    const manager = createMockManager({
      type: 'redis',
      options: { url: process.env.REDIS_URL, keyPrefix: prefix },
    });
    await redis.init(manager, manager.options.database.options);

    try {
      await Promise.all([
        redis.set('players.g1.guildId', 'g1'),
        redis.set('players.g1.volume', 85),
        redis.set('players.g1.current', { encoded: 'abc', position: 0 }),
        redis.set('players.g1.queue', [{ encoded: 'q1' }]),
      ]);
      await redis.set('players.g1.current.position', 4200);

      assert.equal(await redis.get('players.g1.volume'), 85);
      assert.equal(await redis.get('players.g1.current.position'), 4200);
      assert.deepEqual(await redis.get('players.g1.queue'), [{ encoded: 'q1' }]);

      const keys = await redis.keys('players.g1.*');
      assert.ok(keys.includes('players.g1.current.position'));
      assert.ok(keys.includes('players.g1.volume'));

      assert.equal(await redis.remove('players.g1.volume'), true);
      assert.equal(await redis.remove('players.g1.volume'), false);
    } finally {
      await redis.clear();
      await redis.shutdown();
    }
  }
);
