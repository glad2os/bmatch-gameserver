const test = require('node:test');
const assert = require('node:assert/strict');
const {sign} = require('jsonwebtoken');
const {Pool} = require('pg');
const {JWTToken, matchmaking} = require('../config/config');
const {findGame, matchOnce} = require('../sockets/matchmaking');

// The tests must not need a running Postgres; status writes go through the same pool.
Pool.prototype.query = async () => ({rows: [{status: 'REGISTERED'}]});

function environment() {
    const values = new Map();
    const zsets = new Map();
    const events = [];
    const redis = {
        get: async key => values.get(key) ?? null,
        set: async (key, value) => { values.set(key, value); return 'OK'; },
        del: async keys => [keys].flat().forEach(key => values.delete(key)),
        expire: async () => true,
        hSet: async (key, field, value) => {
            const hash = values.get(key) || {};
            const fields = typeof field === 'object' ? field : {[field]: value};
            Object.assign(hash, fields);
            values.set(key, hash);
        },
        hGet: async (key, field) => values.get(key)?.[field] ?? null,
        hGetAll: async key => ({...(values.get(key) || {})}),
        zAdd: async (key, {score, value}) => {
            const set = zsets.get(key) || new Map();
            set.set(String(value), score); zsets.set(key, set); return 1;
        },
        zRem: async (key, value) => zsets.get(key)?.delete(String(value)) ? 1 : 0,
        zRange: async key => [...(zsets.get(key)?.keys() || [])]
            .sort((a, b) => zsets.get(key).get(a) - zsets.get(key).get(b))
    };
    const sockets = new Map();
    const io = {
        sockets: {sockets},
        to: target => ({emit: (name, value) => events.push({target, name, value})})
    };
    const socket = id => ({
        id, handlers: {}, on(name, handler) { this.handlers[name] = handler; },
        join: async () => {}, emit: (name, value) => events.push({target: id, name, value})
    });
    async function user(id, mmr = 2000) {
        await redis.set(`gameserver:user:${id}`, JSON.stringify({id, username: `player${id}`, mmr}));
        return sign({}, JWTToken, {subject: String(id), expiresIn: '1h'});
    }
    async function authenticate(socket, id) {
        socket.data = {userId: String(id), user: JSON.parse(await redis.get(`gameserver:user:${id}`))};
        return socket;
    }
    return {redis, io, socket, user, authenticate, events, values};
}

test('four queued players in one band are put into a game together', async () => {
    const e = environment();
    const sockets = [];
    for (let id = 1; id <= 4; id++) {
        const socket = await e.authenticate(e.socket(`ws${id}`), id);
        e.io.sockets.sockets.set(`ws${id}`, socket);
        findGame(e.io, socket, e.redis);
        await socket.handlers.findGame({token: await e.user(id)});
        sockets.push(socket);
    }

    await matchOnce(e.io, e.redis);

    const found = e.events.filter(event => event.name === 'matchFound');
    assert.equal(found.length, 4);
    const uuid = found[0].value.uuid;
    const players = JSON.parse(e.values.get(`Game:${uuid}`).LobbyData).players;
    assert.deepEqual(players.sort(), [1, 2, 3, 4]);
    assert.equal(await e.redis.get('UserGame:3'), uuid);
});

test('a long-waiting player gets a table filled with bots', async () => {
    const e = environment();
    const socket = await e.authenticate(e.socket('ws1'), 1);
    e.io.sockets.sockets.set('ws1', socket);
    findGame(e.io, socket, e.redis);
    await socket.handlers.findGame({token: await e.user(1)});
    const key = 'Matchmaking:1';
    const entry = e.values.get(key);
    entry.since = String(Date.now() - matchmaking.botFillMs - 1000);

    await matchOnce(e.io, e.redis);

    const uuid = e.events.find(event => event.name === 'matchFound').value.uuid;
    const lobby = JSON.parse(e.values.get(`Game:${uuid}`).LobbyData);
    assert.deepEqual(lobby.players, [1]);
    assert.equal(lobby.bots.length, 3);
    assert.ok(lobby.bots.every(bot => bot.type === 'Bot'));
});

test('bands further apart than the window wait for a better match', async () => {
    const e = environment();
    const first = await e.authenticate(e.socket('ws1'), 1);
    const far = await e.authenticate(e.socket('ws2'), 2);
    findGame(e.io, first, e.redis);
    findGame(e.io, far, e.redis);
    await first.handlers.findGame({token: await e.user(1, 1000)});
    await far.handlers.findGame({token: await e.user(2, 5000)});

    await matchOnce(e.io, e.redis);

    assert.equal(e.events.filter(event => event.name === 'matchFound').length, 0);
    assert.equal(await e.redis.get('UserGame:1'), null);
});

test('cancelFind leaves the queue without disconnecting', async () => {
    const e = environment();
    const socket = await e.authenticate(e.socket('ws1'), 1);
    findGame(e.io, socket, e.redis);
    await socket.handlers.findGame({token: await e.user(1)});
    assert.deepEqual(await e.redis.zRange('Matchmaking'), ['1']);

    const answer = await new Promise(resolve => socket.handlers.cancelFind({}, resolve));
    assert.deepEqual(answer, {ok: true});
    assert.deepEqual(await e.redis.zRange('Matchmaking'), []);
    assert.equal(await e.redis.hGet('Matchmaking:1', 'socket'), null);
    assert.ok(e.events.some(event => event.name === 'matchCancelled' && event.target === 'ws1'));
});

test('quick play is refused while the player sits in a normal lobby', async () => {
    const e = environment();
    const socket = await e.authenticate(e.socket('ws1'), 1);
    await e.redis.hSet('Socket:ws1', {lobbyID: 'player1#1000-3000'});
    findGame(e.io, socket, e.redis);

    await socket.handlers.findGame({token: await e.user(1)});

    assert.deepEqual(await e.redis.zRange('Matchmaking'), []);
    const message = JSON.parse(e.events.find(event => event.name === 'systemMessage').value);
    assert.equal(message.message, 'Leave the lobby before quick play');
});
