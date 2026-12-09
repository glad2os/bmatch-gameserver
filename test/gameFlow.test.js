const {test} = require('node:test');
const assert = require('node:assert/strict');
const {sign} = require('jsonwebtoken');
const {Pool} = require('pg');
const {JWTToken, idleGameTimeoutMs} = require('../config/config');
const {joinLobby, createLobby, generateGame} = require('../sockets/lobbyws');
const {openedBubble, userPause, joinServer, disconnectServer, listenForExpiredMessages, chatMessage, leaveGame} = require('../sockets/gamews');
const {withGameLock} = require('../utils/gameLock');
const {setTimer, getRemainingTime} = require('../utils/getGameData');
const {endGame} = require('../utils/endGameHandler');
const {handleUserAuthentication} = require('../utils/userAuth');
const {socketAuth} = require('../utils/socketAuth');
const {findProgress} = require('../gameLogic/botChance');

function environment() {
    const values = new Map();
    const ttls = new Map();
    const redis = {
        get: async key => values.get(key) ?? null,
        set: async (key, value, options = {}) => {
            if (options.NX && values.has(key)) return null;
            values.set(key, value); if (options.EX) ttls.set(key, options.EX); return 'OK';
        },
        hGet: async (key, field) => values.get(key)?.[field] ?? null,
        hGetAll: async key => ({...(values.get(key) || {})}),
        hSet: async (key, field, value) => {
            const hash = values.get(key) || {};
            const fields = typeof field === 'object' ? field : {[field]: value};
            for (const [name, val] of Object.entries(fields)) hash[name] = String(val);
            values.set(key, hash);
        },
        hSetNX: async (key, field, value) => {
            if (await redis.hGet(key, field) !== null) return false;
            await redis.hSet(key, field, value); return true;
        },
        hIncrBy: async (key, field, amount) => {
            const value = Number(await redis.hGet(key, field) || 0) + amount;
            await redis.hSet(key, field, value); return value;
        },
        hDel: async (key, field) => { delete values.get(key)?.[field]; },
        exists: async key => Number(values.has(key)),
        expire: async (key, seconds) => { ttls.set(key, seconds); return true; },
        ttl: async key => ttls.get(key) ?? -1,
        del: async keys => [keys].flat().forEach(key => values.delete(key)),
        rPush: async (key, value) => {
            const list = values.get(key) || [];
            list.push(value); values.set(key, list); return list.length;
        },
        lRange: async key => [...(values.get(key) || [])]
    };
    const events = [];
    const io = {to: target => ({emit: (name, value) => events.push({target, name, value})})};
    const published = [];
    const channel = {publish: (exchange, key, content, options) => published.push({exchange, key, content, options}), ack() {}, consume: async (queue, handler) => { channel.consumer = handler; }};
    const socket = id => ({id, handlers: {}, on(name, handler) { this.handlers[name] = handler; }, join: async () => {}});
    async function user(id) {
        const profile = {id, username: `player${id}`, mmr: 2000};
        await redis.set(`gameserver:user:${id}`, JSON.stringify(profile));
        return sign({}, JWTToken, {subject: String(id), expiresIn: '1h'});
    }
    async function authenticate(socket, id) {
        socket.data = {
            userId: String(id),
            user: JSON.parse(await redis.get(`gameserver:user:${id}`))
        };
        return socket;
    }
    async function game() {
        await redis.hSet('Game:game', {
            LobbyData: JSON.stringify({players: [1, 2], bots: [], readyPlayers: 0}),
            CurrentPlayer: JSON.stringify({id: 1, username: 'player1', type: 'Player', actionPoints: 2}),
            GameArea: JSON.stringify(Array.from({length: 100}, (_, i) => Math.floor(i / 2) + 1)),
            GamePaused: 'false', LastActionId: '0',
            'Action:0': JSON.stringify({openBubbles: [], requestedBubbles: {}})
        });
        await redis.expire('Game:game', 21600);
    }
    return {redis, io, channel, socket, user, authenticate, game, events, ttls, published};
}

// No external database is required; cached safe profiles exercise real JWT/auth paths.
const queries = [];
Pool.prototype.query = async (text, params) => { queries.push({text, params}); return {rows: [{status: 'REGISTERED'}]}; };
const replayInserts = () => queries.filter(query => query.text.includes('INSERT INTO game_replays'));

test('four simultaneous human joins persist; fifth and unauthorized bot are rejected', async () => {
    const e = environment();
    const clients = [];
    for (let id = 1; id <= 5; id++) {
        const token = await e.user(id);
        const socket = await e.authenticate(e.socket(`ws${id}`), id);
        joinLobby(e.io, socket, e.redis);
        createLobby(e.io, socket, e.redis);
        generateGame(e.io, socket, e.redis);
        clients.push({socket, token});
    }
    const created = await new Promise(resolve => clients[0].socket.handlers.createLobby({}, resolve));
    const lobbyID = created.lobbyID;
    await Promise.all(clients.slice(1, 4).map(({socket, token}) => socket.handlers.join({lobbyID, token})));
    assert.equal(JSON.parse(await e.redis.hGet(`Lobby:${lobbyID}`, 'Players')).length, 4);
    await clients[4].socket.handlers.join({lobbyID, token: clients[4].token});
    assert.equal(JSON.parse(e.events.at(-1).value).message, 'Lobby is full');
    await clients[1].socket.handlers.join({lobbyID, token: clients[1].token, type: 'Bot'});
    assert.match(JSON.parse(e.events.at(-1).value).message, /Only the lobby admin/);
    await clients[1].socket.handlers.generateGame({token: clients[1].token});
    assert.match(JSON.parse(e.events.at(-1).value).message, /Only the lobby admin/);
    await clients[0].socket.handlers.generateGame({token: clients[0].token});
    const uuid = e.events.at(-1).value.uuid;
    assert.ok(uuid);
    assert.equal(await e.redis.get('UserGame:4'), uuid);
    assert.equal(e.ttls.get(`Game:${uuid}`), 21600);
});

test('the server generates a random lobby id and keeps the admin by user id', async () => {
    const e = environment();
    await e.user(1); await e.user(2);
    const owner = await e.authenticate(e.socket('ws1'), 1);
    createLobby(e.io, owner, e.redis);
    const created = await new Promise(resolve => owner.handlers.createLobby({}, resolve));
    assert.equal(created.ok, true);
    assert.match(created.lobbyID, /^[A-Z2-7]{10}$/);
    assert.equal(await e.redis.hGet(`Lobby:${created.lobbyID}`, 'Admin'), '1');
    assert.equal(await e.redis.hGet(`Lobby:${created.lobbyID}`, 'MmrRange'), '1000-3000');
    assert.equal(JSON.parse(await e.redis.hGet(`Lobby:${created.lobbyID}`, 'Players'))[0].type, 'Admin');

    // The id is not a credential: another user joining the shareable link stays a Player.
    const guest = await e.authenticate(e.socket('ws2'), 2);
    joinLobby(e.io, guest, e.redis);
    await guest.handlers.join({lobbyID: created.lobbyID});
    assert.equal(JSON.parse(await e.redis.hGet(`Lobby:${created.lobbyID}`, 'Players'))
        .find(player => player.id === 2).type, 'Player');
    await guest.handlers.join({lobbyID: created.lobbyID, type: 'Bot'});
    assert.match(JSON.parse(e.events.at(-1).value).message, /Only the lobby admin/);
});

test('join on an unknown lobby is rejected instead of making the caller admin', async () => {
    const e = environment(); await e.user(1);
    const socket = await e.authenticate(e.socket('ws1'), 1);
    joinLobby(e.io, socket, e.redis);
    await socket.handlers.join({lobbyID: 'NOSUCHLOBBY'});
    assert.equal(JSON.parse(e.events.at(-1).value).message, 'Lobby not found');
    assert.equal(await e.redis.hGet('Lobby:NOSUCHLOBBY', 'Players'), null);
});

test('two users can create lobbies without colliding', async () => {
    const e = environment(); await e.user(1); await e.user(2);
    const first = await e.authenticate(e.socket('ws1'), 1);
    const second = await e.authenticate(e.socket('ws2'), 2);
    createLobby(e.io, first, e.redis);
    createLobby(e.io, second, e.redis);
    const one = await new Promise(resolve => first.handlers.createLobby({}, resolve));
    const two = await new Promise(resolve => second.handlers.createLobby({}, resolve));
    assert.notEqual(one.lobbyID, two.lobbyID);
    assert.equal(await e.redis.hGet(`Lobby:${one.lobbyID}`, 'Admin'), '1');
    assert.equal(await e.redis.hGet(`Lobby:${two.lobbyID}`, 'Admin'), '2');
});

test('simultaneous repeated clicks cannot create a matched pair', async () => {
    const e = environment(); await e.game();
    const token = await e.user(1); const socket = await e.authenticate(e.socket('ws1'), 1);
    openedBubble(e.io, socket, e.redis, e.channel);
    await Promise.all([0, 0, 0].map(bubbleId => socket.handlers.sendOpenedBubble({token, gameUUID: 'game', bubbleId})));
    const action = JSON.parse(await e.redis.hGet('Game:game', 'Action:1'));
    assert.deepEqual(action.openBubbles, []);
    assert.equal(action.requestedBubbles.bubbleId, 0);
    assert.equal(await e.redis.hGet('Game:game', 'LastActionId'), '1');
    await socket.handlers.sendOpenedBubble({token, gameUUID: 'game', bubbleId: 1});
    const matched = JSON.parse(await e.redis.hGet('Game:game', 'Action:2'));
    assert.equal(matched.openBubbles.length, 2);
    // The owner of a found pair is stored so clients can colour it after a reconnect.
    assert.deepEqual(matched.openBubbles.map(bubble => bubble.openedBy), [{type: 'Player', id: 1}, {type: 'Player', id: 1}]);
    await socket.handlers.sendOpenedBubble({token, gameUUID: 'game', bubbleId: 0});
    assert.equal(await e.redis.hGet('Game:game', 'LastActionId'), '2');
});

test('pause rejects spectators, stops timer, resumes remainder and uses per-user cooldown', async () => {
    const e = environment(); await e.game();
    const token = await e.user(1); const token2 = await e.user(2); const guestToken = await e.user(3);
    const player = await e.authenticate(e.socket('player'), 1);
    const guest = await e.authenticate(e.socket('guest'), 3);
    const other = await e.authenticate(e.socket('other'), 2);
    userPause(e.io, player, e.redis, e.channel);
    userPause(e.io, guest, e.redis, e.channel);
    userPause(e.io, other, e.redis, e.channel);
    await setTimer(e.channel, e.redis, 'game', 17);
    await guest.handlers.userPause({token: guestToken, gameUUID: 'game'});
    assert.equal(await e.redis.hGet('Game:game', 'GameUserPaused'), null);
    await player.handlers.userPause({token, gameUUID: 'game'});
    assert.equal(await getRemainingTime(e.redis, 'game'), 0);
    assert.equal(JSON.parse(await e.redis.hGet('Game:game', 'GameUserPaused')).paused, 'true');
    await player.handlers.userPause({token, gameUUID: 'game'});
    assert.ok(await getRemainingTime(e.redis, 'game') > 16);
    await player.handlers.userPause({token, gameUUID: 'game'});
    assert.match(JSON.parse(e.events.at(-1).value).message, /5 minutes/);
    await other.handlers.userPause({gameUUID: 'game'});
    assert.equal(JSON.parse(await e.redis.hGet('Game:game', 'GameUserPaused')).paused, 'true');
});

test('stale timers are ignored; timeouts skip turns until the game has been idle for the limit', async () => {
    const e = environment(); await e.game();
    // Four humans so each seat times out once before any timeout streak reaches the bot threshold.
    await e.redis.hSet('Game:game', 'LobbyData', JSON.stringify({players: [1, 2, 3, 4], bots: [], readyPlayers: 4}));
    for (let id = 1; id <= 4; id++) await e.user(id);
    let acks = 0; e.channel.ack = () => acks++;
    await listenForExpiredMessages(e.io, e.redis, e.channel);
    const fire = async () => {
        const turnId = Number(await e.redis.hGet('Game:game', 'TurnId'));
        await e.channel.consumer({content: Buffer.from(JSON.stringify({gameUUID: 'game', turnId}))});
    };
    await e.redis.hSet('Game:game', 'LastMoveAt', String(Date.now()));
    await setTimer(e.channel, e.redis, 'game', 30);
    await e.channel.consumer({content: Buffer.from(JSON.stringify({gameUUID: 'game', turnId: 0}))});
    assert.equal(await e.redis.hGet('Game:game', 'LastActionId'), '0');
    // Recent human activity: every timeout only skips the turn.
    for (let i = 0; i < 4; i++) await fire();
    assert.equal(await e.redis.hGet('Game:game', 'GameOver'), null);
    assert.equal(await e.redis.hGet('Game:game', 'LastActionId'), '4');
    assert.equal(JSON.parse(await e.redis.hGet('Game:game', 'LobbyData')).bots.length, 0);
    // No human move for longer than the limit: the next timeout ends the game.
    await e.redis.hSet('Game:game', 'LastMoveAt', String(Date.now() - idleGameTimeoutMs - 1000));
    const inserts = replayInserts().length;
    await fire();
    await endGame(e.io, e.redis, e.channel, 'game');
    assert.equal(acks, 6);
    // An abandoned game without a human move is not recorded and is removed from Redis.
    assert.equal(await e.redis.exists('Game:game'), 0);
    assert.equal(await e.redis.exists('Game:game:Events'), 0);
    assert.equal(replayInserts().length, inserts);
    assert.deepEqual(e.events.filter(event => event.name === 'gameOver').map(event => event.value.reason), ['abandoned']);
});

test('repeated timeouts give the seat to a bot and a reconnect takes it back', async () => {
    const e = environment(); await e.game(); await e.user(1); await e.user(2);
    await listenForExpiredMessages(e.io, e.redis, e.channel);
    const fire = async () => {
        const turnId = Number(await e.redis.hGet('Game:game', 'TurnId'));
        await e.channel.consumer({content: Buffer.from(JSON.stringify({gameUUID: 'game', turnId}))});
    };
    await e.redis.hSet('Game:game', 'LastMoveAt', String(Date.now()));
    await e.redis.hSet('Game:game', 'TimeoutStreak:1', '1');   // second consecutive timeout
    await setTimer(e.channel, e.redis, 'game', 30);
    await fire();

    const lobby = JSON.parse(await e.redis.hGet('Game:game', 'LobbyData'));
    assert.equal(lobby.bots.length, 1);
    assert.deepEqual(
        [lobby.bots[0].id, lobby.bots[0].seatOf, lobby.bots[0].reason], ['bot-for-1', 1, 'timeout']);
    assert.deepEqual(JSON.parse(await e.redis.hGet('Game:game', 'CurrentPlayer')).id, 'bot-for-1');
    const listed = e.events.filter(event => event.name === 'playerList').at(-1).value;
    assert.deepEqual(listed.map(player => player.id), ['bot-for-1', 2]);

    // The player reconnects: the bot leaves the seat and the timeout streak is forgotten.
    const socket = await e.authenticate(e.socket('ws1'), 1);
    joinServer(e.io, socket, e.redis, e.channel);
    const joined = await new Promise(resolve => socket.handlers.join({gameUUID: 'game'}, resolve));
    assert.equal(joined.player, true);
    const restored = JSON.parse(await e.redis.hGet('Game:game', 'LobbyData'));
    assert.deepEqual(restored.bots, []);
    assert.equal(await e.redis.hGet('Game:game', 'TimeoutStreak:1'), null);
    assert.equal(JSON.parse(await e.redis.hGet('Game:game', 'CurrentPlayer')).id, 1);
    const returned = e.events.filter(event => event.name === 'playerList').at(-1).value;
    assert.deepEqual(returned.map(player => [player.id, player.type]), [[1, 'Player'], [2, 'Player']]);
});

test('a player absent after timeout substitutions is still in the replay and rated', async () => {
    const e = environment(); await e.user(1);
    // One human and three bots; only the last pair (bubbles 98 and 99) is still closed, so the bots
    // finish the game in one turn after the human's seat is taken.
    const found = Array.from({length: 98}, (_, i) => ({bubbleId: i, bubbleImg: Math.floor(i / 2) + 1}));
    await e.redis.hSet('Game:game', {
        LobbyData: JSON.stringify({
            players: [1],
            bots: ['bot-0', 'bot-1', 'bot-2'].map(id => ({id, username: id, type: 'Bot', lastSuccessfulAttempt: 0})),
            readyPlayers: 1
        }),
        CurrentPlayer: JSON.stringify({id: 1, username: 'player1', type: 'Player', actionPoints: 2}),
        GameArea: JSON.stringify(Array.from({length: 100}, (_, i) => Math.floor(i / 2) + 1)),
        GamePaused: 'false', LastActionId: '0', LastMoveAt: String(Date.now()),
        'TimeoutStreak:1': '1',   // the second consecutive timeout
        'Action:0': JSON.stringify({openBubbles: found, requestedBubbles: {}})
    });
    await e.redis.expire('Game:game', 21600);
    await listenForExpiredMessages(e.io, e.redis, e.channel);
    await setTimer(e.channel, e.redis, 'game', 30);
    const turnId = Number(await e.redis.hGet('Game:game', 'TurnId'));
    const inserts = replayInserts().length;
    await e.channel.consumer({content: Buffer.from(JSON.stringify({gameUUID: 'game', turnId}))});

    const deadline = Date.now() + 20000;
    while (replayInserts().length === inserts && Date.now() < deadline) {
        await new Promise(resolve => setTimeout(resolve, 50));
    }
    const insert = replayInserts().at(-1);
    assert.ok(insert, 'the finished game is saved');
    const players = JSON.parse(insert.params[4]);
    const human = players.find(player => player.type === 'Player' && player.id === 1);
    assert.ok(human, 'the player whose seat the bot took is in replay.players');
    assert.equal(human.left, true);
    assert.equal(e.events.filter(event => event.name === 'gameOver').at(-1).value.reason, 'completed');
});

test('chat is delivered while the game lock is held', async () => {
    const e = environment(); await e.game();
    const token = await e.user(1); const guestToken = await e.user(3);
    await e.redis.hSet('Game:game', 'PlayersSockets', JSON.stringify(['ws1']));
    const socket = await e.authenticate(e.socket('ws1'), 1); const guest = await e.authenticate(e.socket('guest'), 3);
    chatMessage(e.io, socket, e.redis);
    chatMessage(e.io, guest, e.redis);
    let release;
    const held = withGameLock('game', () => new Promise(resolve => { release = resolve; }));
    await socket.handlers.chatMessage({gameUUID: 'game', token, message: 'hi', username: 'spoofed'});
    const message = e.events.find(event => event.name === 'receiveMessage');
    assert.deepEqual(message, {target: 'ws1', name: 'receiveMessage', value: {message: 'hi', username: 'player1'}});
    await guest.handlers.chatMessage({gameUUID: 'game', token: guestToken, message: 'hi'});
    assert.equal(e.events.at(-1).value.username, 'System');
    release(); await held;
});

test('bot turn runs in the background and does not hold the game lock between clicks', async () => {
    const e = environment(); await e.game(); await e.user(1);
    const bot = {id: 'bot-0', username: 'Bot0', type: 'Bot', lastSuccessfulAttempt: 0};
    await e.redis.hSet('Game:game', {
        LobbyData: JSON.stringify({players: [1], bots: [bot], readyPlayers: 1}),
        // Bubble i has image i + 1, so every bot pick misses and the turn passes back to player 1.
        GameArea: JSON.stringify(Array.from({length: 100}, (_, i) => i + 1)),
        LastMoveAt: String(Date.now())
    });
    const published = [];
    e.channel.publish = (exchange, route, content) => published.push(JSON.parse(content));
    await listenForExpiredMessages(e.io, e.redis, e.channel);
    await setTimer(e.channel, e.redis, 'game', 30);

    // Player 1 times out; the handler hands the turn to the bot and returns without waiting for it.
    const started = Date.now();
    await e.channel.consumer({content: Buffer.from(JSON.stringify(published.at(-1)))});
    assert.ok(Date.now() - started < 500);
    assert.equal(JSON.parse(await e.redis.hGet('Game:game', 'CurrentPlayer')).type, 'Bot');
    assert.equal(await e.redis.hGet('Game:game', 'GamePaused'), 'true');

    // While the bot plays, other handlers get the lock almost immediately.
    await new Promise(resolve => setTimeout(resolve, 1200));
    const lockStarted = Date.now();
    await withGameLock('game', async () => {});
    assert.ok(Date.now() - lockStarted < 200);

    const deadline = Date.now() + 10000;
    while (JSON.parse(await e.redis.hGet('Game:game', 'CurrentPlayer')).type === 'Bot' && Date.now() < deadline) {
        await new Promise(resolve => setTimeout(resolve, 50));
    }
    await withGameLock('game', async () => {});
    assert.equal(JSON.parse(await e.redis.hGet('Game:game', 'CurrentPlayer')).id, 1);
    assert.equal(await e.redis.hGet('Game:game', 'GamePaused'), 'false');
    assert.equal(await e.redis.exists('Game:game:BotRunning'), 0);
    assert.equal(published.length, 2);
    assert.ok(e.events.some(event => event.name === 'closeBubbles'));
    // The bot's progress comes as its own small event; the player list is not resent for it.
    const attempt = JSON.parse(await e.redis.hGet('Game:game', 'LobbyData')).bots[0].lastSuccessfulAttempt;
    assert.deepEqual(e.events.filter(event => event.name === 'botProgress').map(event => event.value),
        [{id: 'bot-0', findProgress: findProgress(attempt)}]);
    assert.ok(!e.events.some(event => event.name === 'playerList'));
    const log = (await e.redis.lRange('Game:game:Events')).map(event => JSON.parse(event));
    assert.deepEqual(log.map(event => event.type), ['timeout', 'turn', 'open', 'open', 'miss', 'turn']);
    assert.deepEqual(log[2].player, {type: 'Bot', id: 'bot-0'});
    assert.deepEqual(log[5].player, {type: 'Player', id: 1});
});

test('a reconnect resumes a bot turn left paused by a failure after another player left', async () => {
    const e = environment(); await e.game(); await e.user(2);
    // The state runBotTurns leaves behind when it fails: the substitute is current, the game is
    // paused on it and the BotRunning lock is gone. The leaver is no longer in userWS.
    const substitute = {
        id: 'bot-for-1', username: 'player1 (bot)', type: 'Bot', lastSuccessfulAttempt: 0,
        seatOf: 1, replaces: {type: 'Player', id: 1}
    };
    await e.redis.hSet('Game:game', {
        LobbyData: JSON.stringify({
            players: [1, 2], leftPlayers: [1], userWS: [], bots: [substitute], readyPlayers: 0
        }),
        CurrentPlayer: JSON.stringify(substitute),
        GameArea: JSON.stringify(Array.from({length: 100}, (_, i) => i + 1)),
        GamePaused: 'true', LastMoveAt: String(Date.now())
    });

    const socket = await e.authenticate(e.socket('ws2'), 2);
    joinServer(e.io, socket, e.redis, e.channel);
    const joined = await new Promise(resolve => socket.handlers.join({gameUUID: 'game'}, resolve));
    assert.equal(joined.player, true);
    // readyPlayers stays at one socket, but the left seat still counts as filled.
    assert.equal(JSON.parse(await e.redis.hGet('Game:game', 'LobbyData')).readyPlayers, 1);

    const deadline = Date.now() + 15000;
    let current;
    while (Date.now() < deadline) {
        current = JSON.parse(await e.redis.hGet('Game:game', 'CurrentPlayer'));
        if (current.type === 'Player' && current.id === 2) break;
        await new Promise(resolve => setTimeout(resolve, 50));
    }
    assert.deepEqual([current.type, current.id], ['Player', 2]);
    assert.equal(await e.redis.hGet('Game:game', 'GamePaused'), 'false');
    assert.equal(await e.redis.exists('Game:game:BotRunning'), 0);
});

test('guests receive action zero and disconnect removes socket tracking', async () => {
    const e = environment(); await e.game(); await e.user(1); await e.user(2);
    const socket = e.socket('guest');
    joinServer(e.io, socket, e.redis, e.channel);
    disconnectServer(e.io, socket, e.redis);
    await socket.handlers.join({gameUUID: 'game'});
    assert.ok(e.events.some(event => event.name === 'gameAction' && event.value.openBubbles.length === 0));
    assert.deepEqual(JSON.parse(await e.redis.hGet('Game:game', 'GuestsSockets')), ['guest']);
    await socket.handlers.disconnect();
    assert.deepEqual(JSON.parse(await e.redis.hGet('Game:game', 'GuestsSockets')), []);
});

test('authentication has the same UserId before and after cache creation', async () => {
    const e = environment(); await e.game(); await e.user(1);
    const data = {gameUUID: 'game'}; const socket = await e.authenticate(e.socket('ws1'), 1);
    const first = await handleUserAuthentication(e.io, data, socket, e.redis);
    const cached = await handleUserAuthentication(e.io, data, socket, e.redis);
    assert.deepEqual(first, cached);
    assert.equal(first.UserId, 1);
    assert.equal(JSON.parse(await e.redis.hGet('Game:game', 'LobbyData')).readyPlayers, 1);
});

test('a player who is still in a running game is offered that game instead of joining a lobby', async () => {
    const e = environment(); await e.game();
    const token = await e.user(1);
    await e.redis.set('UserGame:1', 'game');
    const query = Pool.prototype.query;
    Pool.prototype.query = async () => ({rows: [{status: 'IN_GAME'}]});
    try {
        const socket = await e.authenticate(e.socket('ws1'), 1);
        joinLobby(e.io, socket, e.redis);
        await socket.handlers.join({lobbyID: 'player2#1000-3000', token});
        assert.deepEqual(e.events.at(-1), {target: 'ws1', name: 'activeGame', value: {uuid: 'game'}});
        assert.equal(await e.redis.hGet('Lobby:player2#1000-3000', 'Players'), null);
    } finally {
        Pool.prototype.query = query;
    }
});

test('leaving on your turn closes the first pick and a bot takes your seat and turn', async () => {
    const e = environment(); await e.game();
    const token = await e.user(1); await e.user(2);
    const socket = await e.authenticate(e.socket('ws1'), 1);
    openedBubble(e.io, socket, e.redis, e.channel);
    leaveGame(e.io, socket, e.redis, e.channel);
    await socket.handlers.sendOpenedBubble({token, gameUUID: 'game', bubbleId: 4});
    await socket.handlers.leaveGame({token, gameUUID: 'game'});

    const lobby = JSON.parse(await e.redis.hGet('Game:game', 'LobbyData'));
    assert.deepEqual(lobby.leftPlayers, [1]);
    assert.ok(e.events.some(event => event.name === 'currentPlayer' && event.value.id === 'bot-for-1'));
    assert.ok(e.events.some(event => event.name === 'closeBubbles' && event.value.firstBubbleId === 4));
    assert.ok(e.events.some(event => event.target === 'ws1' && event.name === 'leftGame'));
    const action = JSON.parse(await e.redis.hGet('Game:game', `Action:${await e.redis.hGet('Game:game', 'LastActionId')}`));
    assert.deepEqual(action.requestedBubbles, {});
    // The seat (and its colour on clients) stays; the substitute says whom it replaces.
    const players = e.events.filter(event => event.name === 'playerList').at(-1).value;
    assert.deepEqual(players.map(player => [player.id, player.type]), [['bot-for-1', 'Bot'], [2, 'Player']]);
    assert.deepEqual(players[0].replaces, {type: 'Player', id: 1});
    const log = (await e.redis.lRange('Game:game:Events', 0, -1)).map(event => JSON.parse(event));
    const leaveAt = log.findIndex(event => event.type === 'leave');
    assert.deepEqual(log.slice(leaveAt, leaveAt + 3).map(event => [event.type, event.player.id]),
        [['leave', 1], ['replace', 1], ['turn', 'bot-for-1']]);
    assert.equal(await e.redis.hGet('Game:game', 'GameOver'), null);
});

test('the game ends when every human player has left', async () => {
    const e = environment(); await e.game();
    const token1 = await e.user(1); const token2 = await e.user(2);
    const first = await e.authenticate(e.socket('ws1'), 1); const second = await e.authenticate(e.socket('ws2'), 2);
    leaveGame(e.io, first, e.redis, e.channel);
    leaveGame(e.io, second, e.redis, e.channel);
    await second.handlers.leaveGame({token: token2, gameUUID: 'game'});
    assert.equal(await e.redis.hGet('Game:game', 'GameOver'), null);
    // A player who left cannot leave (or act) again.
    await second.handlers.leaveGame({token: token2, gameUUID: 'game'});
    assert.equal(e.events.filter(event => event.name === 'leftGame').length, 1);
    const inserts = replayInserts().length;
    await first.handlers.leaveGame({token: token1, gameUUID: 'game'});
    assert.equal(await e.redis.exists('Game:game'), 0);
    assert.equal(replayInserts().length, inserts);
    assert.equal(e.events.filter(event => event.name === 'gameOver').length, 1);
});

test('an abandoned game with a human move is saved and published instead of dodging MMR', async () => {
    const e = environment(); await e.game();
    const token = await e.user(1);
    // One person and three bots: leaving ends the game, but the move already played is kept.
    await e.redis.hSet('Game:game', 'LobbyData', JSON.stringify({
        players: [1],
        bots: ['bot-0', 'bot-1', 'bot-2'].map(id => ({id, username: id, type: 'Bot', lastSuccessfulAttempt: 0})),
        readyPlayers: 1
    }));
    const socket = await e.authenticate(e.socket('ws1'), 1);
    openedBubble(e.io, socket, e.redis, e.channel);
    leaveGame(e.io, socket, e.redis, e.channel);
    const inserts = replayInserts().length;

    // A matching pair keeps the turn, so no bot turn races with the leave.
    await socket.handlers.sendOpenedBubble({token, gameUUID: 'game', bubbleId: 0});
    await socket.handlers.sendOpenedBubble({token, gameUUID: 'game', bubbleId: 1});
    await socket.handlers.leaveGame({token, gameUUID: 'game'});

    const latest = e.events.filter(event => event.name === 'gameOver').at(-1);
    assert.equal(latest.value.reason, 'abandoned');
    assert.equal(replayInserts().length, inserts + 1);
    const [uuid, , , , players, , events, summary] = replayInserts().at(-1).params;
    assert.equal(uuid, 'game');
    assert.deepEqual(JSON.parse(players).filter(player => player.type === 'Player')
        .map(player => [player.id, player.left]), [[1, true]]);
    const log = JSON.parse(events);
    assert.ok(log.some(event => event.type === 'open' && event.player.type === 'Player'));
    assert.deepEqual(log.at(-1), {...log.at(-1), type: 'end', reason: 'abandoned'});
    assert.ok(JSON.parse(summary).pairs.some(entry => entry.player.id === 1 && entry.pairs === 1));
    // Analytics rates it from the same event as a completed game.
    const published = e.published.filter(event => event.exchange === 'game_events').at(-1);
    assert.equal(published.key, 'game.completed');
    assert.deepEqual(JSON.parse(published.content), {gameUUID: 'game'});
    assert.equal(e.ttls.get('Game:game'), 600);
});

test('a completed game is saved as a replay with every move and kept briefly in Redis', async () => {
    const e = environment(); await e.game();
    const token = await e.user(1); await e.user(2);
    // 49 pairs are already found (bubbles 0..97); player 1 opens the last pair.
    const found = Array.from({length: 98}, (_, i) => ({bubbleId: i, bubbleImg: Math.floor(i / 2) + 1}));
    await e.redis.hSet('Game:game', 'Action:0', JSON.stringify({openBubbles: found, requestedBubbles: {}}));
    const socket = await e.authenticate(e.socket('ws1'), 1);
    openedBubble(e.io, socket, e.redis, e.channel);
    chatMessage(e.io, socket, e.redis);
    await socket.handlers.chatMessage({gameUUID: 'game', token, message: 'last one'});
    await socket.handlers.sendOpenedBubble({token, gameUUID: 'game', bubbleId: 98});
    await socket.handlers.sendOpenedBubble({token, gameUUID: 'game', bubbleId: 99});

    // The results screen gets pairs per seat and the winners with the game over event.
    const [over] = e.events.filter(event => event.name === 'gameOver').map(event => event.value);
    assert.equal(over.reason, 'completed');
    assert.equal(over.debug, false);
    assert.deepEqual(over.pairs.find(entry => entry.player.id === 1), {player: {type: 'Player', id: 1}, pairs: 1});
    assert.deepEqual(over.winners, [{type: 'Player', id: 1}]);
    const [insert] = replayInserts().slice(-1);
    assert.ok(insert, 'replay saved');
    const completedEvent = e.published.find(event => event.exchange === 'game_events');
    assert.equal(completedEvent.key, 'game.completed');
    assert.deepEqual(JSON.parse(completedEvent.content), {gameUUID: 'game'});
    const [uuid, lobbyId, , , players, board, events, summary] = insert.params;
    assert.equal(uuid, 'game');
    assert.equal(lobbyId, undefined);
    assert.deepEqual(JSON.parse(players).map(player => [player.type, player.id, player.username]), [['Player', 1, 'player1'], ['Player', 2, 'player2']]);
    assert.equal(JSON.parse(board).length, 100);
    const log = JSON.parse(events);
    assert.deepEqual(log.map(event => event.type), ['chat', 'open', 'open', 'match', 'end']);
    assert.deepEqual(log[3], {...log[3], player: {type: 'Player', id: 1}, bubbles: [98, 99]});
    assert.ok(log.every(event => typeof event.t === 'number'));
    assert.deepEqual(JSON.parse(summary).winners, [{type: 'Player', id: 1}]);
    assert.equal(e.ttls.get('Game:game'), 600);
    assert.equal(e.ttls.get('Game:game:Events'), 600);
});

test('"debug end" plays every turn automatically to a real end and saves the replay as debug', async () => {
    const e = environment(); await e.game();
    const token = await e.user(1); await e.user(2); const spectatorToken = await e.user(3);
    // 48 pairs found; bubbles 96..99 (two pairs) are still closed.
    const found = Array.from({length: 96}, (_, i) => ({bubbleId: i, bubbleImg: Math.floor(i / 2) + 1}));
    await e.redis.hSet('Game:game', 'Action:0', JSON.stringify({openBubbles: found, requestedBubbles: {}}));
    await e.redis.hSet('Game:game', 'PlayersSockets', JSON.stringify(['ws1']));
    const socket = await e.authenticate(e.socket('ws1'), 1); const spectator = await e.authenticate(e.socket('ws3'), 3);
    chatMessage(e.io, socket, e.redis, e.channel);
    chatMessage(e.io, spectator, e.redis, e.channel);
    openedBubble(e.io, socket, e.redis, e.channel);

    await spectator.handlers.chatMessage({gameUUID: 'game', token: spectatorToken, message: 'debug end'});
    assert.equal(await e.redis.hGet('Game:game', 'Debug'), null);

    const inserts = replayInserts().length;
    await socket.handlers.chatMessage({gameUUID: 'game', token, message: '  Debug End '});
    assert.equal(await e.redis.hGet('Game:game', 'Debug'), '1');
    assert.ok(e.events.some(event => event.name === 'debugMode'));
    assert.ok(!e.events.some(event => event.name === 'receiveMessage' && event.value.message.trim().toLowerCase() === 'debug end'));
    // Manual clicks are ignored while the game plays itself.
    const pointer = await e.redis.hGet('Game:game', 'LastActionId');
    await socket.handlers.sendOpenedBubble({token, gameUUID: 'game', bubbleId: 96});
    assert.equal(await e.redis.hGet('Game:game', 'LastActionId'), pointer);

    const deadline = Date.now() + 20000;
    while (replayInserts().length === inserts && Date.now() < deadline) await new Promise(resolve => setTimeout(resolve, 50));
    const [insert] = replayInserts().slice(-1);
    assert.ok(replayInserts().length > inserts, 'debug game finished and was saved');
    assert.equal(insert.params[8], true);
    assert.equal(e.published.filter(event => event.exchange === 'game_events').length, 0);
    const log = JSON.parse(insert.params[6]);
    assert.equal(log[0].type, 'debug');
    assert.equal(log.filter(event => event.type === 'match').length, 2);
    // Human turns were played by the bot logic and recorded as the human.
    assert.ok(log.some(event => event.type === 'open' && event.player.type === 'Player'));
    assert.equal(log.at(-1).type, 'end');
    assert.equal(JSON.parse(insert.params[7]).debug, true);
    // No turn timer is published in debug mode.
    assert.ok(!e.events.some(event => event.name === 'timeRequested' && event.value === 30));
});

test('handshake auth stores the user id and profile, refuses a bad token and lets guests in', async () => {
    const e = environment(); const token = await e.user(1);
    const connect = async auth => {
        const socket = {handshake: {auth}, data: {}};
        let error = null;
        await socketAuth(socket, err => { error = err ?? null; }, e.redis);
        return {socket, error};
    };
    const player = await connect({token});
    assert.equal(player.error, null);
    assert.equal(player.socket.data.userId, '1');
    assert.equal(player.socket.data.user.username, 'player1');
    const guest = await connect({});
    assert.equal(guest.error, null);
    assert.equal(guest.socket.data.userId, undefined);
    const forged = await connect({token: sign({}, 'another secret', {subject: '1'})});
    assert.equal(forged.error.message, 'unauthorized');
    const expired = await connect({token: sign({}, JWTToken, {subject: '1', expiresIn: -10})});
    assert.equal(expired.error.message, 'unauthorized');
});

test('an expired access token does not stop moves on a socket authenticated earlier', async () => {
    const e = environment(); await e.game(); await e.user(1);
    const token = sign({}, JWTToken, {subject: '1', expiresIn: 1});
    const socket = {id: 'ws1', handshake: {auth: {token}}, data: {}, handlers: {},
        on(name, handler) { this.handlers[name] = handler; }, join: async () => {}};
    let error = null;
    await socketAuth(socket, err => { error = err ?? null; }, e.redis);
    assert.equal(error, null);

    await new Promise(resolve => setTimeout(resolve, 1100));
    openedBubble(e.io, socket, e.redis, e.channel);
    const answer = await new Promise(resolve =>
        socket.handlers.sendOpenedBubble({gameUUID: 'game', bubbleId: 0}, resolve));
    assert.deepEqual(answer, {ok: true, actionId: 1});
});

test('reconnecting with a new token keeps the seat count and the turn order', async () => {
    const e = environment(); await e.game();
    const firstToken = await e.user(1);
    const secondToken = sign({jti: 'refreshed'}, JWTToken, {subject: '1', expiresIn: '1h'});
    const connect = async token => {
        const socket = {id: `ws-${token.slice(-8)}`, handshake: {auth: {token}}, data: {}, handlers: {},
            on(name, handler) { this.handlers[name] = handler; }, join: async () => {}};
        await socketAuth(socket, () => {}, e.redis);
        joinServer(e.io, socket, e.redis, e.channel);
        openedBubble(e.io, socket, e.redis, e.channel);
        return socket;
    };

    const first = await connect(firstToken);
    await new Promise(resolve => first.handlers.join({gameUUID: 'game'}, resolve));
    assert.equal(JSON.parse(await e.redis.hGet('Game:game', 'LobbyData')).readyPlayers, 1);

    // A refresh produced a different token; the player is still user 1.
    assert.notEqual(firstToken, secondToken);
    const second = await connect(secondToken);
    const joined = await new Promise(resolve => second.handlers.join({gameUUID: 'game'}, resolve));
    assert.deepEqual(joined, {ok: true, actionId: 0, player: true});
    const lobby = JSON.parse(await e.redis.hGet('Game:game', 'LobbyData'));
    assert.equal(lobby.readyPlayers, 1);
    assert.deepEqual(lobby.userWS, [{id: 1, ws: second.id}]);

    const answer = await new Promise(resolve =>
        second.handlers.sendOpenedBubble({gameUUID: 'game', bubbleId: 0}, resolve));
    assert.deepEqual(answer, {ok: true, actionId: 1});
});

test('moves use the handshake token, are acknowledged with the game version and stale ones are refused', async () => {
    const e = environment(); await e.game(); await e.user(1);
    const socket = await e.authenticate(e.socket('ws1'), 1);
    openedBubble(e.io, socket, e.redis, e.channel);
    const move = data => new Promise(resolve => socket.handlers.sendOpenedBubble({gameUUID: 'game', ...data}, resolve));

    // No token in the message: the handshake one is used.
    assert.deepEqual(await move({bubbleId: 0, actionId: 0}), {ok: true, actionId: 1});
    const broadcast = e.events.filter(event => event.name === 'gameAction').at(-1).value;
    assert.equal(broadcast.actionId, 1);
    assert.equal(JSON.parse(await e.redis.hGet('Game:game', 'Action:1')).actionId, 1);

    // The same click again (a retry, or sent late after a reconnect) is for an old version.
    assert.deepEqual(await move({bubbleId: 1, actionId: 0}), {ok: false, reason: 'stale', actionId: 1});
    assert.equal(await e.redis.hGet('Game:game', 'LastActionId'), '1');
    assert.deepEqual(await move({bubbleId: 0, actionId: 1}), {ok: false, reason: 'invalidMove', actionId: 1});
    assert.deepEqual(await move({bubbleId: 1, actionId: 1}), {ok: true, actionId: 2});

    // Spectators are told why their move was not applied.
    await e.user(3); const guest = await e.authenticate(e.socket('guest'), 3);
    openedBubble(e.io, guest, e.redis, e.channel);
    const refused = await new Promise(resolve => guest.handlers.sendOpenedBubble({gameUUID: 'game', bubbleId: 2, actionId: 2}, resolve));
    assert.deepEqual(refused, {ok: false, reason: 'notAPlayer', actionId: 2});
});

test('joining again after a reconnect moves the player to the new socket and resends the state', async () => {
    const e = environment(); await e.game(); await e.user(1); await e.user(2);
    const join = socket => new Promise(resolve => socket.handlers.join({gameUUID: 'game'}, resolve));
    const first = await e.authenticate(e.socket('ws1'), 1);
    joinServer(e.io, first, e.redis, e.channel);
    disconnectServer(e.io, first, e.redis);
    assert.deepEqual(await join(first), {ok: true, actionId: 0, player: true});
    await first.handlers.disconnect();
    assert.deepEqual(JSON.parse(await e.redis.hGet('Game:game', 'PlayersSockets')), []);

    const second = await e.authenticate(e.socket('ws1-reconnected'), 1);
    joinServer(e.io, second, e.redis, e.channel);
    assert.deepEqual(await join(second), {ok: true, actionId: 0, player: true});
    assert.deepEqual(JSON.parse(await e.redis.hGet('Game:game', 'PlayersSockets')), ['ws1-reconnected']);
    const lobby = JSON.parse(await e.redis.hGet('Game:game', 'LobbyData'));
    assert.equal(lobby.readyPlayers, 1);
    assert.deepEqual(lobby.userWS, [{id: 1, ws: 'ws1-reconnected'}]);
    const resent = new Set(e.events.filter(event => event.target === 'ws1-reconnected').map(event => event.name));
    for (const name of ['gameAction', 'timeRequested', 'isPaused']) assert.ok(resent.has(name), name);
    // The current player goes to the room, which the new socket has joined.
    assert.equal(e.events.at(-3).name, 'currentPlayer');
    assert.equal(e.events.at(-3).target, 'game');
});

test('moves are broadcast as changes; a joining client gets the whole board with its version', async () => {
    const e = environment(); await e.game(); await e.user(1); await e.user(2);
    const found = [{bubbleId: 10, bubbleImg: 6, openedBy: {type: 'Player', id: 2}}, {bubbleId: 11, bubbleImg: 6, openedBy: {type: 'Player', id: 2}}];
    await e.redis.hSet('Game:game', 'Action:0', JSON.stringify({openBubbles: found, requestedBubbles: {}}));
    const socket = await e.authenticate(e.socket('ws1'), 1);
    openedBubble(e.io, socket, e.redis, e.channel);
    joinServer(e.io, socket, e.redis, e.channel);
    const actions = () => e.events.filter(event => event.name === 'gameAction').map(event => event.value);

    await socket.handlers.sendOpenedBubble({gameUUID: 'game', bubbleId: 0, actionId: 0});
    await socket.handlers.sendOpenedBubble({gameUUID: 'game', bubbleId: 1, actionId: 1});
    const [first, pair] = actions();
    assert.deepEqual(first, {
        actionId: 1, requestedBubbles: {bubbleId: 0, bubbleImg: 1, openedBy: {type: 'Player', id: 1}},
        sender: {type: 'Player', id: 1}, matched: [], opened: 2
    });
    assert.equal(pair.actionId, 2);
    assert.deepEqual(pair.matched.map(bubble => bubble.bubbleId), [0, 1]);
    assert.equal(pair.opened, 4);
    assert.equal(pair.openBubbles, undefined);

    await socket.handlers.join({gameUUID: 'game'});
    const snapshot = actions().at(-1);
    assert.equal(snapshot.actionId, 2);
    assert.deepEqual(snapshot.openBubbles.map(bubble => bubble.bubbleId), [10, 11, 0, 1]);
});
