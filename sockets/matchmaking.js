const {randomUUID} = require('node:crypto');
const logger = require('../utils/logger');
const {withGameLock} = require('../utils/gameLock');
const {generateArea} = require('../gameLogic/areaGenerator');
const {setStatusById} = require('../utils/getPostgresqlUserData');
const {postgresConfig, matchmaking} = require('../config/config');
const {emitSystemMessage} = require('../utils/getLobbyData');
const {socketUser} = require('../utils/socketAuth');

const QUEUE = 'Matchmaking';
const entryKey = id => `Matchmaking:${id}`;

// Players waiting for the same MMR band; the band widens with waiting time and bots fill a
// table that has waited long enough for four humans.
function findGame(io, socket, redisClient) {
    socket.on('findGame', async (data = {}) => {
        try {
            const user = await socketUser(redisClient, socket);
            if (!user) throw new Error('Sign in to play');
            const active = await redisClient.get(`UserGame:${user.id}`);
            if (active) return socket.emit('activeGame', {uuid: active});

            await redisClient.zAdd(QUEUE, {score: Number(user.mmr) || 0, value: String(user.id)});
            await redisClient.hSet(entryKey(user.id), {
                username: user.username, mmr: Number(user.mmr) || 0,
                socket: socket.id, since: String(Date.now())
            });
            socket.emit('matchQueued');
        } catch (error) {
            emitSystemMessage(io, socket, error.message);
        }
    });

    socket.on('disconnect', () => remove(redisClient, socket.id).catch(error =>
        logger.error({err: error}, 'Failed to remove socket from matchmaking:')));
}

async function remove(redisClient, socketId) {
    const pending = await redisClient.zRange(QUEUE, 0, -1);
    for (const id of pending) {
        if (await redisClient.hGet(entryKey(id), 'socket') === socketId) {
            await redisClient.zRem(QUEUE, id);
            await redisClient.del(entryKey(id));
        }
    }
}

async function startGame(io, redisClient, realIds, bots) {
    const uuid = randomUUID();
    const gameKey = `Game:${uuid}`;
    await redisClient.hSet(gameKey, {
        LobbyData: JSON.stringify({players: realIds, bots, readyPlayers: 0, lobbyId: `matchmaking-${uuid}`}),
        GameArea: JSON.stringify(generateArea()),
        LastActionId: 0,
        'Action:0': JSON.stringify({openBubbles: [], requestedBubbles: {}, sender: {}, serverTime: new Date().toISOString()}),
        GamePaused: 'true',
        LastMoveAt: String(Date.now())
    });
    await redisClient.expire(gameKey, 6 * 60 * 60);

    for (const id of realIds) {
        await redisClient.set(`UserGame:${id}`, uuid, {EX: 6 * 60 * 60});
        // A status write must not lose the match that is already created in Redis.
        try {
            await setStatusById(id, 'IN_GAME', postgresConfig);
        } catch (error) {
            logger.error({err: error}, `Failed to set the game status of user ${id}:`);
        }
        const socketId = await redisClient.hGet(entryKey(id), 'socket');
        await redisClient.zRem(QUEUE, String(id));
        await redisClient.del(entryKey(id));
        const socket = io.sockets?.sockets?.get(socketId);
        socket?.join(uuid);
        io.to(socketId ?? String(id)).emit('matchFound', {uuid});
    }
    logger.info({uuid, players: realIds.length, bots: bots.length}, 'Match started');
}

async function matchOnce(io, redisClient) {
    await withGameLock('matchmaking', async () => {
        const ids = await redisClient.zRange(QUEUE, 0, -1);
        if (!ids.length) return;

        const first = await redisClient.hGetAll(entryKey(ids[0]));
        const firstMmr = Number(first.mmr) || 0;
        const waited = Date.now() - Number(first.since || Date.now());
        const window = matchmaking.windowBase + matchmaking.windowGrowthPerSecond * (waited / 1000);

        const chosen = [];
        for (const id of ids) {
            const entry = await redisClient.hGetAll(entryKey(id));
            if (Math.abs((Number(entry.mmr) || 0) - firstMmr) > window) continue;
            chosen.push({id: Number(id), entry});
            if (chosen.length === 4) break;
        }

        if (chosen.length < 4) {
            if (waited < matchmaking.botFillMs) return;
            const missing = 4 - chosen.length;
            const bots = Array.from({length: missing}, (_, index) => ({
                id: `bot-mm-${randomUUID()}`, username: `Bot${index + 1}`, type: 'Bot', mmr: firstMmr
            }));
            await startGame(io, redisClient, chosen.map(entry => entry.id), bots);
            return;
        }
        await startGame(io, redisClient, chosen.map(entry => entry.id), []);
    });
}

function startMatchmaking(io, redisClient) {
    const timer = setInterval(() => matchOnce(io, redisClient)
        .catch(error => logger.error({err: error}, 'Matchmaking pass failed:')), matchmaking.intervalMs);
    timer.unref();
    return () => clearInterval(timer);
}

module.exports = {findGame, startMatchmaking, matchOnce};
