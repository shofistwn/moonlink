"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.Redis = void 0;
const Memory_1 = require("./Memory");
const MOONLINK_OPTION_KEYS = new Set([
    'client',
    'url',
    'keyPrefix',
    'connectTimeout',
    'quitOnShutdown',
]);
const IO_CONCURRENCY_LIMIT = 32;
function isPlainObject(value) {
    return Boolean(value) && typeof value === 'object' && !Array.isArray(value);
}
async function mapWithConcurrency(items, limit, fn) {
    if (items.length === 0)
        return [];
    const results = new Array(items.length);
    let index = 0;
    const workers = Array.from({ length: Math.min(limit, items.length) }, async () => {
        while (index < items.length) {
            const current = index++;
            results[current] = await fn(items[current]);
        }
    });
    await Promise.all(workers);
    return results;
}
class Redis {
    client;
    ownsClient = false;
    quitOnShutdown = false;
    prefix = 'moonlink';
    initialized = false;
    closing = false;
    initPromise;
    shutdownPromise;
    errorHandlerClient;
    queues = new Map();
    pendingBatches = new Map();
    clearBarrier = Promise.resolve();
    async init(manager, options) {
        if (this.initialized)
            return;
        if (this.initPromise)
            return this.initPromise;
        if (this.shutdownPromise) {
            await this.shutdownPromise.catch(() => { });
        }
        this.initPromise = (async () => {
            const opts = options ?? manager?.options?.database?.options ?? {};
            const defaultPrefix = manager?.clientId ? `moonlink:${manager.clientId}` : 'moonlink';
            this.prefix = (opts.keyPrefix ?? defaultPrefix).replace(/:+$/, '') || defaultPrefix;
            const connectTimeout = opts.connectTimeout ?? 10000;
            this.ownsClient = !opts.client;
            this.quitOnShutdown = opts.quitOnShutdown ?? this.ownsClient;
            if (opts.client) {
                this.client = opts.client;
            }
            else {
                let IORedis;
                try {
                    const resolved = require.resolve('ioredis', { paths: [__dirname, process.cwd()] });
                    IORedis = require(resolved);
                }
                catch {
                    throw new Error('ioredis is required for the Redis database provider. Install it with: npm install ioredis');
                }
                const ioOptions = {};
                for (const [k, v] of Object.entries(opts)) {
                    if (!MOONLINK_OPTION_KEYS.has(k) && v !== undefined) {
                        ioOptions[k] = v;
                    }
                }
                this.client = opts.url
                    ? new IORedis(opts.url, ioOptions)
                    : new IORedis(ioOptions);
            }
            if (this.errorHandlerClient !== this.client && typeof this.client.on === 'function') {
                this.errorHandlerClient = this.client;
                this.client.on('error', (err) => {
                    manager?.emit?.('debug', `[Redis] ${err?.message ?? err}`);
                });
            }
            try {
                await this.pingWithTimeout(connectTimeout);
            }
            catch (err) {
                if (this.ownsClient) {
                    try {
                        if (typeof this.client.disconnect === 'function') {
                            this.client.disconnect(false);
                        }
                        else {
                            await this.client.quit().catch(() => { });
                        }
                    }
                    catch {
                    }
                }
                throw err;
            }
            this.closing = false;
            this.shutdownPromise = undefined;
            this.initialized = true;
        })();
        try {
            await this.initPromise;
        }
        finally {
            this.initPromise = undefined;
        }
    }
    async pingWithTimeout(timeoutMs) {
        if (timeoutMs <= 0) {
            await this.client.ping();
            return;
        }
        let timer;
        try {
            await Promise.race([
                this.client.ping(),
                new Promise((_, reject) => {
                    timer = setTimeout(() => {
                        reject(new Error(`Redis connection timed out after ${timeoutMs}ms`));
                    }, timeoutMs);
                }),
            ]);
        }
        finally {
            if (timer !== undefined)
                clearTimeout(timer);
        }
    }
    assertInitialized() {
        if (!this.initialized || this.closing) {
            throw new Error(this.closing ? 'Redis database is shutting down' : 'Redis database is not initialized');
        }
    }
    getBucketKey(parts) {
        return parts.length === 1
            ? `${this.prefix}:${parts[0]}`
            : `${this.prefix}:${parts[0]}.${parts[1]}`;
    }
    getClientKeyPrefix() {
        return this.client.options?.keyPrefix ?? '';
    }
    stripClientPrefix(key) {
        const clientPrefix = this.getClientKeyPrefix();
        return clientPrefix && key.startsWith(clientPrefix)
            ? key.slice(clientPrefix.length)
            : key;
    }
    enqueueBucket(bucketKey, task) {
        const prev = this.queues.get(bucketKey) ?? Promise.resolve();
        const barrier = this.clearBarrier;
        const run = prev.catch(() => { }).then(() => barrier).then(task);
        const tracked = run.then(() => undefined, () => undefined);
        this.queues.set(bucketKey, tracked);
        tracked.finally(() => {
            if (this.queues.get(bucketKey) === tracked) {
                this.queues.delete(bucketKey);
            }
        });
        return run;
    }
    async drainSubQueues(rootSegment) {
        const subPrefix = `${this.prefix}:${rootSegment}.`;
        for (const k of this.pendingBatches.keys()) {
            if (k.startsWith(subPrefix)) {
                this.pendingBatches.delete(k);
            }
        }
        const pending = [];
        for (const [k, queuePromise] of this.queues.entries()) {
            if (k.startsWith(subPrefix)) {
                pending.push(queuePromise);
            }
        }
        if (pending.length > 0) {
            await Promise.all(pending);
        }
    }
    async ensureEmptySentinel(bucketKey) {
        const remaining = await this.client.hlen(bucketKey);
        if (remaining === 0) {
            await this.client.hset(bucketKey, '', '{}');
        }
        else if (remaining === 1) {
            const sentinel = await this.client.hget(bucketKey, '');
            if (sentinel !== null && sentinel !== '{}') {
                await this.client.hset(bucketKey, '', '{}');
            }
        }
    }
    async replaceHash(bucketKey, hsetArgs) {
        if (typeof this.client.multi === 'function') {
            const results = await this.client.multi().del(bucketKey).hset(bucketKey, ...hsetArgs).exec();
            if (results) {
                for (const [err] of results) {
                    if (err)
                        throw err;
                }
            }
            return;
        }
        await this.client.del(bucketKey);
        await this.client.hset(bucketKey, ...hsetArgs);
    }
    async delBuckets(bucketKeys) {
        if (bucketKeys.length === 0)
            return 0;
        const counts = await mapWithConcurrency(bucketKeys, IO_CONCURRENCY_LIMIT, (k) => this.client.del(k));
        return counts.reduce((sum, n) => sum + n, 0);
    }
    async scanKeys(matchPattern) {
        const clientPrefix = this.getClientKeyPrefix();
        const fullMatch = `${clientPrefix}${matchPattern}`;
        const results = [];
        let cursor = '0';
        do {
            const [nextCursor, batch] = await this.client.scan(cursor, 'MATCH', fullMatch, 'COUNT', 100);
            cursor = String(nextCursor);
            for (const rawKey of batch) {
                results.push(this.stripClientPrefix(rawKey));
            }
        } while (cursor !== '0');
        return results;
    }
    deserializeHash(raw) {
        const entries = Object.entries(raw);
        if (entries.length === 0)
            return undefined;
        if (entries.length === 1 && entries[0][0] === '') {
            return JSON.parse(entries[0][1]);
        }
        const obj = {};
        for (const [field, val] of entries) {
            if (field === '' || field === '__proto__' || field === 'prototype' || field === 'constructor')
                continue;
            obj[field] = JSON.parse(val);
        }
        return obj;
    }
    async get(key) {
        this.assertInitialized();
        if (!key)
            return undefined;
        let parts;
        try {
            parts = (0, Memory_1.validatePathParts)(key);
        }
        catch {
            return undefined;
        }
        const bucketKey = this.getBucketKey(parts);
        this.pendingBatches.delete(bucketKey);
        return this.enqueueBucket(bucketKey, async () => {
            if (parts.length === 1) {
                await this.drainSubQueues(parts[0]);
                const raw = await this.client.hgetall(bucketKey);
                const rootParsed = Object.keys(raw).length > 0 ? this.deserializeHash(raw) : undefined;
                const subBuckets = await this.scanKeys(`${this.prefix}:${parts[0]}.*`);
                if (subBuckets.length === 0)
                    return rootParsed;
                const result = isPlainObject(rootParsed)
                    ? { ...rootParsed }
                    : Object.create(null);
                const subPrefix = `${this.prefix}:${parts[0]}.`;
                const subEntries = await mapWithConcurrency(subBuckets, IO_CONCURRENCY_LIMIT, async (subKey) => {
                    const subRaw = await this.client.hgetall(subKey);
                    return [subKey.slice(subPrefix.length), this.deserializeHash(subRaw)];
                });
                for (const [subName, parsed] of subEntries) {
                    if (parsed !== undefined) {
                        result[subName] = parsed;
                    }
                }
                return (Object.keys(result).length > 0 ? result : undefined);
            }
            if (parts.length === 2) {
                const raw = await this.client.hgetall(bucketKey);
                if (Object.keys(raw).length > 0) {
                    return this.deserializeHash(raw);
                }
                const rootRaw = await this.client.hget(`${this.prefix}:${parts[0]}`, '');
                if (rootRaw === null)
                    return undefined;
                const rootVal = JSON.parse(rootRaw);
                return (0, Memory_1.getNestedValue)(rootVal, parts.slice(1));
            }
            const field = parts[2];
            const rawField = await this.client.hget(bucketKey, field);
            if (rawField !== null) {
                const parsed = JSON.parse(rawField);
                return parts.length === 3
                    ? parsed
                    : (0, Memory_1.getNestedValue)(parsed, parts.slice(3));
            }
            const rootRaw = await this.client.hget(`${this.prefix}:${parts[0]}`, '');
            if (rootRaw !== null) {
                const rootVal = JSON.parse(rootRaw);
                return (0, Memory_1.getNestedValue)(rootVal, parts.slice(1));
            }
            return undefined;
        });
    }
    async set(key, value) {
        this.assertInitialized();
        if (!key)
            return;
        const parts = (0, Memory_1.validatePathParts)(key);
        const serialized = value === undefined ? undefined : JSON.stringify(value);
        if (value !== undefined && serialized === undefined) {
            throw new TypeError('Redis storage value is not JSON-serializable');
        }
        const bucketKey = this.getBucketKey(parts);
        let batch = this.pendingBatches.get(bucketKey);
        if (!batch) {
            let resolveReady;
            const readyPromise = new Promise((res) => {
                resolveReady = res;
            });
            batch = {
                mutations: new Map(),
                readyPromise,
                resolveReady,
            };
            this.pendingBatches.set(bucketKey, batch);
            const currentBatch = batch;
            batch.promise = this.enqueueBucket(bucketKey, async () => {
                await currentBatch.readyPromise;
                return this.executeBatch(bucketKey, currentBatch);
            });
            queueMicrotask(() => {
                if (this.pendingBatches.get(bucketKey) === currentBatch) {
                    this.pendingBatches.delete(bucketKey);
                }
                currentBatch.resolveReady();
            });
        }
        batch.mutations.delete(key);
        batch.mutations.set(key, { parts, value, serialized });
        return batch.promise;
    }
    async executeBatch(bucketKey, batch) {
        const mutations = Array.from(batch.mutations.values());
        if (mutations.length === 0)
            return;
        const definedEarlier = new Set();
        const fieldsToFetch = new Set();
        let hasBucketReset = false;
        for (const { parts } of mutations) {
            if (parts.length === 2) {
                definedEarlier.clear();
                fieldsToFetch.clear();
                hasBucketReset = true;
            }
            else if (parts.length === 3) {
                definedEarlier.add(parts[2]);
                fieldsToFetch.delete(parts[2]);
            }
            else if (parts.length >= 4 && !hasBucketReset && !definedEarlier.has(parts[2])) {
                fieldsToFetch.add(parts[2]);
            }
        }
        const inBatchFields = new Map();
        if (fieldsToFetch.size > 0) {
            const fetched = await Promise.all(Array.from(fieldsToFetch).map(async (field) => {
                const raw = await this.client.hget(bucketKey, field);
                return [field, raw !== null ? JSON.parse(raw) : undefined];
            }));
            for (const [field, val] of fetched) {
                inBatchFields.set(field, val);
            }
        }
        let shouldClearBucketBeforeFlush = false;
        let shouldDeleteBucket = false;
        let replacePrimitive;
        const pendingHset = new Map();
        const pendingHdel = new Set();
        const dirty4SegFields = new Set();
        for (const { parts, value, serialized } of mutations) {
            if (parts.length === 1) {
                await this.drainSubQueues(parts[0]);
                const subBuckets = await this.scanKeys(`${this.prefix}:${parts[0]}.*`);
                await this.delBuckets(subBuckets);
                shouldClearBucketBeforeFlush = false;
                replacePrimitive = undefined;
                pendingHset.clear();
                pendingHdel.clear();
                inBatchFields.clear();
                dirty4SegFields.clear();
                if (value === undefined) {
                    shouldDeleteBucket = true;
                }
                else {
                    shouldDeleteBucket = false;
                    await this.replaceHash(bucketKey, ['', serialized]);
                }
                continue;
            }
            if (parts.length === 2) {
                pendingHset.clear();
                pendingHdel.clear();
                inBatchFields.clear();
                dirty4SegFields.clear();
                shouldClearBucketBeforeFlush = true;
                if (value === undefined) {
                    shouldDeleteBucket = true;
                    replacePrimitive = undefined;
                }
                else if (isPlainObject(value)) {
                    shouldDeleteBucket = false;
                    replacePrimitive = undefined;
                    for (const [k, v] of Object.entries(value)) {
                        if (v !== undefined) {
                            const s = JSON.stringify(v);
                            if (s !== undefined) {
                                pendingHset.set(k, s);
                            }
                        }
                    }
                }
                else {
                    shouldDeleteBucket = false;
                    replacePrimitive = serialized;
                }
                continue;
            }
            if (parts.length === 3) {
                const field = parts[2];
                dirty4SegFields.delete(field);
                inBatchFields.delete(field);
                if (value === undefined) {
                    if (!shouldClearBucketBeforeFlush) {
                        pendingHdel.add(field);
                    }
                    pendingHset.delete(field);
                }
                else {
                    shouldDeleteBucket = false;
                    pendingHset.set(field, serialized);
                    pendingHdel.delete(field);
                }
                continue;
            }
            const field = parts[2];
            let fieldObj = inBatchFields.get(field);
            if (fieldObj === undefined && !inBatchFields.has(field)) {
                const pendingRaw = pendingHset.get(field);
                if (pendingRaw !== undefined) {
                    fieldObj = JSON.parse(pendingRaw);
                    inBatchFields.set(field, fieldObj);
                }
            }
            if (!isPlainObject(fieldObj)) {
                if (value === undefined) {
                    continue;
                }
                fieldObj = Object.create(null);
            }
            shouldDeleteBucket = false;
            pendingHdel.delete(field);
            if (value === undefined) {
                (0, Memory_1.deleteNestedValue)(fieldObj, parts.slice(3));
            }
            else {
                (0, Memory_1.setNestedValue)(fieldObj, parts.slice(3), isPlainObject(value) ? JSON.parse(serialized) : value);
            }
            inBatchFields.set(field, fieldObj);
            dirty4SegFields.add(field);
        }
        if (shouldDeleteBucket) {
            await this.client.del(bucketKey);
            return;
        }
        for (const field of dirty4SegFields) {
            pendingHset.set(field, JSON.stringify(inBatchFields.get(field)));
        }
        const hsetArgs = [];
        if (shouldClearBucketBeforeFlush && replacePrimitive !== undefined) {
            hsetArgs.push('', replacePrimitive);
        }
        for (const [field, val] of pendingHset.entries()) {
            hsetArgs.push(field, val);
        }
        if (pendingHdel.size > 0) {
            const deleted = await this.client.hdel(bucketKey, ...Array.from(pendingHdel));
            if (deleted > 0 && hsetArgs.length === 0) {
                await this.ensureEmptySentinel(bucketKey);
            }
        }
        if (shouldClearBucketBeforeFlush) {
            await this.replaceHash(bucketKey, hsetArgs.length > 0 ? hsetArgs : ['', '{}']);
        }
        else if (hsetArgs.length > 0) {
            await this.client.hset(bucketKey, ...hsetArgs);
        }
    }
    async has(key) {
        return (await this.get(key)) !== undefined;
    }
    async remove(key) {
        this.assertInitialized();
        if (!key)
            return false;
        const parts = (0, Memory_1.validatePathParts)(key);
        const bucketKey = this.getBucketKey(parts);
        this.pendingBatches.delete(bucketKey);
        return this.enqueueBucket(bucketKey, async () => {
            if (parts.length === 1) {
                await this.drainSubQueues(parts[0]);
                const subBuckets = await this.scanKeys(`${this.prefix}:${parts[0]}.*`);
                let deleted = await this.delBuckets(subBuckets);
                deleted += await this.client.del(bucketKey);
                return deleted > 0;
            }
            if (parts.length === 2) {
                const deleted = await this.client.del(bucketKey);
                if (deleted > 0)
                    return true;
                const rootKey = `${this.prefix}:${parts[0]}`;
                const rootRaw = await this.client.hget(rootKey, '');
                if (rootRaw === null)
                    return false;
                const rootVal = JSON.parse(rootRaw);
                const removed = (0, Memory_1.deleteNestedValue)(rootVal, parts.slice(1));
                if (removed) {
                    await this.client.hset(rootKey, '', JSON.stringify(rootVal));
                }
                return removed;
            }
            if (parts.length === 3) {
                const deleted = await this.client.hdel(bucketKey, parts[2]);
                if (deleted > 0) {
                    await this.ensureEmptySentinel(bucketKey);
                    return true;
                }
                const rootKey = `${this.prefix}:${parts[0]}`;
                const rootRaw = await this.client.hget(rootKey, '');
                if (rootRaw === null)
                    return false;
                const rootVal = JSON.parse(rootRaw);
                const removed = (0, Memory_1.deleteNestedValue)(rootVal, parts.slice(1));
                if (removed) {
                    await this.client.hset(rootKey, '', JSON.stringify(rootVal));
                }
                return removed;
            }
            const field = parts[2];
            const existingRaw = await this.client.hget(bucketKey, field);
            if (existingRaw !== null) {
                const fieldObj = JSON.parse(existingRaw);
                const removed = (0, Memory_1.deleteNestedValue)(fieldObj, parts.slice(3));
                if (removed) {
                    await this.client.hset(bucketKey, field, JSON.stringify(fieldObj));
                }
                return removed;
            }
            const rootKey = `${this.prefix}:${parts[0]}`;
            const rootRaw = await this.client.hget(rootKey, '');
            if (rootRaw === null)
                return false;
            const rootVal = JSON.parse(rootRaw);
            const removed = (0, Memory_1.deleteNestedValue)(rootVal, parts.slice(1));
            if (removed) {
                await this.client.hset(rootKey, '', JSON.stringify(rootVal));
            }
            return removed;
        });
    }
    async keys(pattern) {
        this.assertInitialized();
        this.pendingBatches.clear();
        const pendingQueues = Array.from(this.queues.values());
        await this.clearBarrier;
        if (pendingQueues.length > 0) {
            await Promise.all(pendingQueues);
        }
        let scanMatch = `${this.prefix}:*`;
        let targetField;
        let rootFallbackKey;
        if (pattern && pattern !== '*') {
            const starIdx = pattern.indexOf('*');
            const staticPrefix = starIdx === -1 ? pattern : pattern.slice(0, starIdx);
            if (staticPrefix) {
                const dotParts = staticPrefix.split('.');
                if (dotParts.length >= 2 && dotParts[0] && dotParts[1]) {
                    scanMatch = `${this.prefix}:${dotParts[0]}.${dotParts[1]}*`;
                    rootFallbackKey = `${this.prefix}:${dotParts[0]}`;
                    if (dotParts.length >= 3 && dotParts[2] && (starIdx === -1 || dotParts.length > 3)) {
                        targetField = dotParts[2];
                    }
                }
                else if (dotParts[0]) {
                    scanMatch = `${this.prefix}:${dotParts[0]}*`;
                }
            }
        }
        const bucketKeys = await this.scanKeys(scanMatch);
        const prefixColon = `${this.prefix}:`;
        const perBucket = await mapWithConcurrency(bucketKeys, IO_CONCURRENCY_LIMIT, async (bucketKey) => {
            const logicalPrefix = bucketKey.slice(prefixColon.length);
            if (targetField !== undefined) {
                const rawField = await this.client.hget(bucketKey, targetField);
                if (rawField === null)
                    return [];
                const fieldPrefix = `${logicalPrefix}.${targetField}`;
                if (rawField.trimStart()[0] !== '{')
                    return [fieldPrefix];
                const parsedField = JSON.parse(rawField);
                return isPlainObject(parsedField)
                    ? (0, Memory_1.flattenObjectKeys)(parsedField, fieldPrefix)
                    : [fieldPrefix];
            }
            const raw = await this.client.hgetall(bucketKey);
            const entries = Object.entries(raw);
            if (entries.length === 0)
                return [];
            if (entries.length === 1 && entries[0][0] === '') {
                const singleRaw = entries[0][1];
                if (singleRaw.trimStart()[0] !== '{')
                    return [logicalPrefix];
                const parsedSingle = JSON.parse(singleRaw);
                return isPlainObject(parsedSingle)
                    ? (0, Memory_1.flattenObjectKeys)(parsedSingle, logicalPrefix)
                    : [logicalPrefix];
            }
            const keys = [];
            for (const [field, val] of entries) {
                if (field === '' || field === '__proto__' || field === 'prototype' || field === 'constructor')
                    continue;
                const fieldPrefix = `${logicalPrefix}.${field}`;
                if (val.trimStart()[0] !== '{') {
                    keys.push(fieldPrefix);
                    continue;
                }
                const parsedVal = JSON.parse(val);
                if (isPlainObject(parsedVal)) {
                    keys.push(...(0, Memory_1.flattenObjectKeys)(parsedVal, fieldPrefix));
                }
                else {
                    keys.push(fieldPrefix);
                }
            }
            return keys;
        });
        let rootFallbackKeys = [];
        if (rootFallbackKey) {
            const rootRaw = await this.client.hget(rootFallbackKey, '');
            if (rootRaw !== null) {
                const rootVal = JSON.parse(rootRaw);
                const rootSeg = rootFallbackKey.slice(prefixColon.length);
                rootFallbackKeys = isPlainObject(rootVal)
                    ? (0, Memory_1.flattenObjectKeys)(rootVal, rootSeg)
                    : [rootSeg];
            }
        }
        const allKeys = rootFallbackKeys.length > 0
            ? Array.from(new Set([...perBucket.flat(), ...rootFallbackKeys]))
            : perBucket.flat();
        if (!pattern || pattern === '*')
            return allKeys;
        const matcher = (0, Memory_1.globToRegExp)(pattern);
        return allKeys.filter((k) => matcher.test(k));
    }
    async clear() {
        this.assertInitialized();
        const prevBarrier = this.clearBarrier;
        let release;
        this.clearBarrier = new Promise((res) => {
            release = res;
        });
        this.pendingBatches.clear();
        const pendingQueues = Array.from(this.queues.values());
        try {
            await prevBarrier;
            if (pendingQueues.length > 0) {
                await Promise.all(pendingQueues);
            }
            const bucketKeys = await this.scanKeys(`${this.prefix}:*`);
            await this.delBuckets(bucketKeys);
        }
        finally {
            release();
        }
    }
    shutdown() {
        if (!this.initialized && !this.shutdownPromise)
            return Promise.resolve();
        if (this.shutdownPromise)
            return this.shutdownPromise;
        this.closing = true;
        this.shutdownPromise = (async () => {
            try {
                await this.clearBarrier;
                while (this.queues.size > 0) {
                    await Promise.all(Array.from(this.queues.values()));
                }
                if (this.quitOnShutdown && this.client && this.client.status !== 'end') {
                    await this.client.quit();
                }
            }
            finally {
                this.initialized = false;
            }
        })();
        return this.shutdownPromise;
    }
}
exports.Redis = Redis;
//# sourceMappingURL=Redis.js.map