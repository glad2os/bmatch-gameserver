const test = require('node:test');
const assert = require('node:assert/strict');

const store = new Map();
let evalCalls = 0;
const redis = {
    set: async (key, value, options = {}) => {
        if (options.NX && store.has(key)) return null;
        store.set(key, value);
        return 'OK';
    },
    eval: async (script, {keys, arguments: args}) => {
        evalCalls++;
        if (store.get(keys[0]) !== args[0]) return 0;
        if (script.includes('pexpire')) return 1;
        return store.delete(keys[0]) ? 1 : 0;
    }
};

const {withGameLock, configureGameLock} = require('../utils/gameLock');
configureGameLock(redis);

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));

test('one game is serialized through the shared lease', async () => {
    const order = [];
    await Promise.all([
        withGameLock('game-a', async () => {
            order.push('first:start');
            await sleep(20);
            order.push('first:end');
        }),
        withGameLock('game-a', async () => order.push('second'))
    ]);

    assert.deepEqual(order, ['first:start', 'first:end', 'second']);
    assert.equal(store.size, 0, 'the lease is released');
});

test('different games do not wait for each other', async () => {
    const order = [];
    await Promise.all([
        withGameLock('game-b', async () => { await sleep(30); order.push('slow'); }),
        withGameLock('game-c', async () => order.push('fast'))
    ]);

    assert.deepEqual(order, ['fast', 'slow']);
});

test('a failed action still releases the lease', async () => {
    await assert.rejects(withGameLock('game-d', async () => {
        throw new Error('boom');
    }), /boom/);

    assert.equal(store.size, 0);
    assert.ok(evalCalls > 0);
});

test('idle waits for queued actions', async () => {
    const {whenGameLocksIdle} = require('../utils/gameLock');
    let release;
    const running = withGameLock('game-e', () => new Promise(resolve => { release = resolve; }));
    let idle = false;
    const waiting = whenGameLocksIdle().then(() => { idle = true; });

    await sleep(10);
    assert.equal(idle, false);
    release();
    await running;
    await waiting;
    assert.equal(idle, true);
});
