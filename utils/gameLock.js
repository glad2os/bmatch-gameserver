const logger = require('../utils/logger');
const {randomUUID} = require('node:crypto');

// Ordering for one game (or lobby) across all replicas. A local promise chain keeps the common
// case in-process; the Redis lease (SET NX PX, renewed, released only by its owner) is what makes
// several replicas safe. The TTL covers a crashed replica, lease renewal covers slow actions.
const pending = new Map();
const LOCK_PREFIX = 'lock:';
const LEASE_MS = 10_000;
const RENEW_MS = LEASE_MS / 3;
const ACQUIRE_TIMEOUT_MS = 10_000;
const RETRY_MS = 25;

let redisClient = null;

function configureGameLock(client) {
    redisClient = client;
}

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms).unref?.());

async function acquire(key) {
    const token = randomUUID();
    const deadline = Date.now() + ACQUIRE_TIMEOUT_MS;
    for (;;) {
        if (await redisClient.set(LOCK_PREFIX + key, token, {NX: true, PX: LEASE_MS})) return token;
        if (Date.now() > deadline) throw new Error(`Could not acquire lock for ${key}`);
        // Jitter so replicas do not retry in lockstep.
        await sleep(RETRY_MS + Math.floor(Math.random() * RETRY_MS));
    }
}

const releaseScript = `
if redis.call('get', KEYS[1]) == ARGV[1] then
  return redis.call('del', KEYS[1])
end
return 0`;

const renewScript = `
if redis.call('get', KEYS[1]) == ARGV[1] then
  return redis.call('pexpire', KEYS[1], ARGV[2])
end
return 0`;

async function withDistributedLock(key, action) {
    const token = await acquire(key);
    const leaseKey = LOCK_PREFIX + key;
    const renewal = setInterval(() => {
        redisClient.eval(renewScript, {keys: [leaseKey], arguments: [token, String(LEASE_MS)]})
            .catch(error => logger.error({err: error}, 'Lock renewal failed:'));
    }, RENEW_MS);
    renewal.unref();

    try {
        return await action();
    } finally {
        clearInterval(renewal);
        await redisClient.eval(releaseScript, {keys: [leaseKey], arguments: [token]})
            .catch(error => logger.error({err: error}, 'Lock release failed:'));
    }
}

function withGameLock(gameUUID, action) {
    const previous = pending.get(gameUUID) || Promise.resolve();
    const result = previous.catch(() => {}).then(() => redisClient
        ? withDistributedLock(gameUUID, action)
        : action());
    const tail = result.catch(() => {});
    pending.set(gameUUID, tail);
    return result.finally(() => {
        if (pending.get(gameUUID) === tail) pending.delete(gameUUID);
    });
}

// Resolves when every queued action has settled; used by the graceful shutdown.
function whenGameLocksIdle() {
    return Promise.allSettled([...pending.values()]);
}

module.exports = {withGameLock, configureGameLock, whenGameLocksIdle};
