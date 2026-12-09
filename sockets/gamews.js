const logger = require('../utils/logger');
const {
    getLobbyData, getGamePlayers, getCurrentGamePlayer, setCurrentGamePlayer,
    arePlayersReady, getActionPointer, getGameArea, getUserFromRedisByUserId,
    setAction, setActionPointer, getAction, setPaused, getPaused, setNextPlayer,
    emitOpenBubbles, emitCloseBubbles, emitGameAction, getGameWebSocketsFromRedis,
    getGameUUIDByGameWS, setTimer, getUserPaused, setUserPaused,
    getRemainingTime, cancelTimer, linkUserWithWebSocket, addGameWebSocketsGuestsToRedis, isActivePlayer,
    isDebugGame
} = require('../utils/getGameData');
const {setStatusById} = require('../utils/getPostgresqlUserData');
const {postgresConfig} = require('../config/config');
const {emitSystemMessage} = require('../utils/getLobbyData');
const {performBotActions} = require('../gameLogic/pseudoRandomBotLogic');
const {handleUserAuthentication} = require('../utils/userAuth');
const {endGame} = require('../utils/endGameHandler');
const {validateMove} = require('../gameLogic/validateMove');
const {withGameLock} = require('../utils/gameLock');
const {recordEvent, playerRef} = require('../utils/gameEvents');
const {idleGameTimeoutMs, turnTimeoutsBeforeBot} = require('../config/config');
const {socketUser, reply} = require('../utils/socketAuth');
const {observeTurn, recordError} = require('../utils/metrics');

async function setupRabbitMQ(channel) {
    await channel.assertExchange('game_timer_delayed', 'x-delayed-message', {
        durable: true, arguments: {'x-delayed-type': 'direct'}
    });
    await channel.assertQueue('game_timer_fired', {durable: true});
    await channel.bindQueue('game_timer_fired', 'game_timer_delayed', 'fire');
    // Delayed follow-up work (closing a miss, retrying an occupied bot lease). Any replica may
    // pick it up, so a replica restart does not lose the action.
    await channel.assertQueue('game_task_fired', {durable: true});
    await channel.bindQueue('game_task_fired', 'game_timer_delayed', 'task');
    // Declared here, not only by the analytics worker, so games finished while the worker is down
    // are still queued. Repeated failures land in the dead-letter queue.
    await channel.assertExchange('game_events', 'topic', {durable: true});
    await channel.assertQueue('analytics_game_completed.dlq', {durable: true});
    await channel.assertQueue('analytics_game_completed', {
        durable: true,
        arguments: {
            'x-dead-letter-exchange': '',
            'x-dead-letter-routing-key': 'analytics_game_completed.dlq'
        }
    });
    await channel.bindQueue('analytics_game_completed', 'game_events', 'game.completed');
}

function scheduleTask(channel, payload, delayMs) {
    return channel.publish('game_timer_delayed', 'task', Buffer.from(JSON.stringify(payload)),
        {headers: {'x-delay': delayMs}, persistent: true});
}

async function isActive(redisClient, uuid) {
    return await redisClient.exists(`Game:${uuid}`) && !await redisClient.hGet(`Game:${uuid}`, 'GameOver');
}

async function finishIfComplete(io, redisClient, channel, uuid) {
    const action = await getAction(redisClient, uuid, await getActionPointer(redisClient, uuid));
    if (action && action.openBubbles.length === 100) {
        await endGame(io, redisClient, channel, uuid, 'completed');
        return true;
    }
    return !await isActive(redisClient, uuid);
}

const botRunningKey = uuid => `Game:${uuid}:BotRunning`;
const timeoutStreakField = userId => `TimeoutStreak:${userId}`;

// A bot takes a human's seat. leaveGame also marks the player as gone; a timeout only covers the
// seat, so the player can still reconnect and get it back (see restoreTimeoutSeat).
async function addSubstitute(io, redisClient, uuid, userId, user, reason) {
    const lobby = await getLobbyData(redisClient, uuid);
    const id = `bot-for-${userId}`;
    let substitute = lobby.bots.find(bot => bot.id === id);
    if (!substitute) {
        substitute = {
            id, username: `${user.username} (bot)`, mmr: 0, type: 'Bot',
            lastSuccessfulAttempt: 0, seatOf: userId, replaces: {type: 'Player', id: userId}, reason
        };
        lobby.bots.push(substitute);
    } else {
        substitute.reason = reason;
    }
    await redisClient.hSet(`Game:${uuid}`, 'LobbyData', JSON.stringify(lobby));
    await recordEvent(redisClient, uuid, {
        type: 'replace', player: {type: 'Player', id: userId}, by: {type: 'Bot', id: substitute.id}
    });
    io.to(uuid).emit('receiveMessage', {
        message: reason === 'timeout'
            ? `${user.username} is not responding, a bot takes the seat`
            : `${user.username} left the game, a bot takes the seat`,
        username: 'System'
    });
    io.to(uuid).emit('playerList', await getGamePlayers(redisClient, uuid));
    return substitute;
}

// The player reconnected: take the timeout substitute off the seat and, if it was the bot's turn,
// give that turn (and a fresh timer) back to the player.
async function restoreTimeoutSeat(io, redisClient, channel, uuid, userId) {
    const lobby = await getLobbyData(redisClient, uuid);
    const index = lobby.bots.findIndex(bot => bot.seatOf === userId && bot.reason === 'timeout');
    if (index === -1) return null;
    const [substitute] = lobby.bots.splice(index, 1);
    await redisClient.hSet(`Game:${uuid}`, 'LobbyData', JSON.stringify(lobby));
    await redisClient.hDel(`Game:${uuid}`, timeoutStreakField(userId));
    await recordEvent(redisClient, uuid, {type: 'return', player: {type: 'Player', id: userId}});
    const players = await getGamePlayers(redisClient, uuid);
    io.to(uuid).emit('playerList', players);
    io.to(uuid).emit('receiveMessage', {
        message: `${players.find(player => player.id === userId)?.username || 'The player'} is back, the seat is theirs again`,
        username: 'System'
    });

    const current = await getCurrentGamePlayer(redisClient, uuid);
    if (current && current.type === 'Bot' && current.id === substitute.id) {
        const player = players.find(entry => entry.type === 'Player' && entry.id === userId);
        if (player) {
            await setCurrentGamePlayer(redisClient, uuid, player);
            await recordEvent(redisClient, uuid, {type: 'turn', player: playerRef(player)});
            io.to(uuid).emit('currentPlayer', player);
            await continueTurn(io, redisClient, channel, uuid);
        }
    }
    return substitute;
}

// Called only while holding the game lock. Bot turns are started in the background and take the
// lock only for their own state changes; the lease also covers recovery after a restart.
async function continueTurn(io, redisClient, channel, uuid) {
    if (await finishIfComplete(io, redisClient, channel, uuid)) return;
    const player = await getCurrentGamePlayer(redisClient, uuid);
    // Bots always play automatically; in debug mode human players do too.
    if (player && (player.type === 'Bot' || await isDebugGame(redisClient, uuid))) {
        const key = botRunningKey(uuid);
        if (!await redisClient.set(key, '1', {NX: true, EX: 120})) {
            const ttl = await redisClient.ttl(key);
            await scheduleTask(channel, {gameUUID: uuid, type: 'resumeBot'},
                Math.max(1, ttl + 1) * 1000);
            return;
        }
        await cancelTimer(redisClient, channel, uuid);
        await setPaused(redisClient, uuid, 'true');
        runBotTurns(io, redisClient, channel, uuid);
        return;
    }
    if (player) {
        await setPaused(redisClient, uuid, 'false');
        await setTimer(channel, redisClient, uuid, 30);
        io.to(uuid).emit('timeRequested', 30);
    }
}

// Runs outside the game lock; hands the turn back to a human (or ends the game) when bots finish.
async function runBotTurns(io, redisClient, channel, uuid) {
    let failed = false;
    try {
        await performBotActions(io, redisClient, {gameUUID: uuid}, channel, action => withGameLock(uuid, action));
    } catch (error) {
        failed = true;
        logger.error({err: error}, 'Bot turn failed:');
    }
    await withGameLock(uuid, async () => {
        await redisClient.del(botRunningKey(uuid));
        if (!await isActive(redisClient, uuid)) return;
        // After a failure, leave the game paused on the bot; the next join retries the turn.
        if (failed) return;
        await continueTurn(io, redisClient, channel, uuid);
    }).catch(error => logger.error({err: error}, 'Failed to finish bot turn:'));
}

async function listenForTaskMessages(io, redisClient, channel) {
    await channel.consume('game_task_fired', async message => {
        if (!message) return;
        channel.ack(message);

        let task;
        try {
            task = JSON.parse(message.content.toString());
        } catch {
            return;
        }

        try {
            await withGameLock(task.gameUUID, async () => {
                if (!task.gameUUID || !await isActive(redisClient, task.gameUUID)) return;

                if (task.type === 'closeBubbles') {
                    // A newer action means another task (or a local retry) already closed the pair.
                    if (await getActionPointer(redisClient, task.gameUUID) !== task.actionId) return;
                    await emitCloseBubbles(io, task.gameUUID, task.bubbles[0], task.bubbles[1]);
                    await setPaused(redisClient, task.gameUUID, 'false');
                    if (!(await getUserPaused(redisClient, task.gameUUID)).paused) {
                        await continueTurn(io, redisClient, channel, task.gameUUID);
                    }
                    return;
                }

                if (task.type === 'resumeBot') {
                    const current = await getCurrentGamePlayer(redisClient, task.gameUUID);
                    if (current && (current.type === 'Bot' || await isDebugGame(redisClient, task.gameUUID))) {
                        await continueTurn(io, redisClient, channel, task.gameUUID);
                    }
                }
            });
        } catch (error) {
            logger.error({err: error}, 'Game task failed:');
            recordError('task');
        }
    });
}

async function listenForExpiredMessages(io, redisClient, channel) {
    await channel.consume('game_timer_fired', async message => {
        if (!message) return;
        channel.ack(message);
        try {
            const {gameUUID: uuid, turnId} = JSON.parse(message.content.toString());
            await withGameLock(uuid, async () => {
                if (!await isActive(redisClient, uuid)) return;
                if (await isDebugGame(redisClient, uuid)) return;
                if (Number(await redisClient.hGet(`Game:${uuid}`, 'TurnId')) !== turnId) return;
                if ((await getUserPaused(redisClient, uuid)).paused) return;
                const current = await getCurrentGamePlayer(redisClient, uuid);
                const pointer = await getActionPointer(redisClient, uuid);
                const action = await getAction(redisClient, uuid, pointer);
                if (!current || current.type === 'Bot' || !action) return;
                // End abandoned games: no human move for idleGameTimeoutMs.
                const lastMoveAt = Number(await redisClient.hGet(`Game:${uuid}`, 'LastMoveAt'));
                if (!lastMoveAt) {
                    await redisClient.hSet(`Game:${uuid}`, 'LastMoveAt', String(Date.now()));
                } else {
                    observeTurn((Date.now() - lastMoveAt) / 1000);
                }
                if (lastMoveAt && Date.now() - lastMoveAt >= idleGameTimeoutMs) {
                    await endGame(io, redisClient, channel, uuid, 'abandoned');
                    return;
                }
                await setPaused(redisClient, uuid, 'true');
                try {
                    await recordEvent(redisClient, uuid, {type: 'timeout', player: playerRef(current)});
                    await cancelTimer(redisClient, channel, uuid);
                    action.requestedBubbles = {};
                    await setAction(redisClient, uuid, pointer + 1, action);
                    await setActionPointer(redisClient, uuid, pointer + 1);

                    // Repeated timeouts mean the player is probably gone (closed the tab): a bot
                    // takes the seat so the table stops waiting 30 seconds on every one of their turns.
                    const streak = await redisClient.hIncrBy(`Game:${uuid}`, timeoutStreakField(current.id), 1);
                    if (streak >= turnTimeoutsBeforeBot) {
                        const lobby = await getLobbyData(redisClient, uuid);
                        if (!lobby.bots.some(bot => bot.seatOf === current.id && bot.reason === 'timeout')) {
                            const user = await getUserFromRedisByUserId(redisClient, current.id);
                            const substitute = await addSubstitute(io, redisClient, uuid, current.id, user, 'timeout');
                            const players = await getGamePlayers(redisClient, uuid);
                            const bot = players.find(player => player.type === 'Bot' && player.id === substitute.id);
                            emitGameAction(io, uuid, action, action.openBubbles.length);
                            if (bot) {
                                await setCurrentGamePlayer(redisClient, uuid, bot);
                                await recordEvent(redisClient, uuid, {type: 'turn', player: playerRef(bot)});
                                io.to(uuid).emit('currentPlayer', bot);
                                await continueTurn(io, redisClient, channel, uuid);
                            }
                            return;
                        }
                    }
                    const next = await setNextPlayer(redisClient, uuid, {UserId: current.id});
                    emitGameAction(io, uuid, action, action.openBubbles.length);
                    io.to(uuid).emit('currentPlayer', next);
                    await continueTurn(io, redisClient, channel, uuid);
                } finally {
                    // A started bot turn keeps the game paused until it hands the turn back.
                    if (await isActive(redisClient, uuid) && !await redisClient.exists(botRunningKey(uuid))) {
                        await setPaused(redisClient, uuid, 'false');
                    }
                }
            });
        } catch (error) {
            logger.error({err: error}, 'Failed to process expired game timer:');
        }
    });
}

// Clients send join on every (re)connect: a new connection has a new socket id that is in no room
// yet, and the answer is the full current state, so whatever was missed while offline is replaced.
// The ack gives the game version (actionId) the client then sends with its moves.
function joinServer(io, socket, redisClient, channel) {
    socket.on('join', async (data = {}, ack) => {
        if (!data.gameUUID) return reply(ack, {ok: false, error: 'gameUUID is required'});
        const uuid = data.gameUUID;
        const userId = socket.data?.userId;
        try {
            if (userId) {
                const profile = await socketUser(redisClient, socket, {refresh: true});
                if (profile?.locked) throw new Error('Account is banned');
            }
            const result = await withGameLock(uuid, async () => {
                if (!await redisClient.exists(`Game:${uuid}`)) throw new Error('Game not found');
                await socket.join(uuid);
                await linkUserWithWebSocket(redisClient, uuid, socket.id);
                // A player whose seat a timeout bot took gets it back when they reconnect.
                if (userId && await isActive(redisClient, uuid)
                    && (await getLobbyData(redisClient, uuid)).players?.includes(Number(userId))) {
                    await restoreTimeoutSeat(io, redisClient, channel, uuid, Number(userId));
                }
                const players = await getGamePlayers(redisClient, uuid);
                io.to(uuid).emit('playerList', players);
                const pointer = await getActionPointer(redisClient, uuid);
                const action = await getAction(redisClient, uuid, pointer);
                if (action) io.to(socket.id).emit('gameAction', {...action, actionId: pointer});
                if (!await isActive(redisClient, uuid)) {
                    io.to(socket.id).emit('gameOver');
                    return {ok: true, actionId: pointer, gameOver: true};
                }
                const auth = userId && await handleUserAuthentication(io, data, socket, redisClient);
                if (!auth) await addGameWebSocketsGuestsToRedis(redisClient, uuid, socket.id);
                let current = await getCurrentGamePlayer(redisClient, uuid);
                // Read after authentication so the reconnect is already in userWS.
                const lobby = await getLobbyData(redisClient, uuid);
                if (auth && arePlayersReady(lobby)) {
                    if (!current) {
                        current = players[0];
                        await setCurrentGamePlayer(redisClient, uuid, current);
                        await recordEvent(redisClient, uuid, {type: 'start', players: players.map(playerRef)});
                        await recordEvent(redisClient, uuid, {type: 'turn', player: playerRef(current)});
                        await continueTurn(io, redisClient, channel, uuid);
                    } else if ((current.type === 'Bot' || await isDebugGame(redisClient, uuid)) &&
                        !(await getUserPaused(redisClient, uuid)).paused) {
                        await continueTurn(io, redisClient, channel, uuid);
                        current = await getCurrentGamePlayer(redisClient, uuid);
                    }
                }
                if (current) io.to(uuid).emit('currentPlayer', current);
                io.to(socket.id).emit('timeRequested', await getRemainingTime(redisClient, uuid));
                io.to(socket.id).emit('isPaused', await getUserPaused(redisClient, uuid));
                if (await isDebugGame(redisClient, uuid)) io.to(socket.id).emit('debugMode', true);
                return {ok: true, actionId: await getActionPointer(redisClient, uuid), player: Boolean(auth)};
            });
            reply(ack, result);
        } catch (error) {
            emitSystemMessage(io, socket, error.message);
            reply(ack, {ok: false, error: error.message});
        }
    });
}

function disconnectServer(io, socket, redisClient) {
    socket.on('disconnect', async () => {
        try {
            const uuid = await getGameUUIDByGameWS(redisClient, socket.id);
            if (!uuid) return;
            await redisClient.del(`GameWS:${socket.id}`);
            await withGameLock(uuid, async () => {
                if (!await redisClient.exists(`Game:${uuid}`)) return;
                for (const field of ['PlayersSockets', 'GuestsSockets']) {
                    const sockets = JSON.parse(await redisClient.hGet(`Game:${uuid}`, field) || '[]');
                    await redisClient.hSet(`Game:${uuid}`, field, JSON.stringify(sockets.filter(id => id !== socket.id)));
                }
            });
        } catch (error) {
            logger.error({err: error}, 'Failed to remove game socket:');
        }
    });
}

// A move is answered through the ack: {ok: true, actionId} once applied, or {ok: false, reason,
// actionId} with the current game version. A client sends the actionId it last saw; a move made for
// another version (a click sent late, after a reconnect or a retry) is refused as 'stale' instead of
// being applied to a board the player has not seen. Clients that send no actionId skip that check.
function openedBubble(io, socket, redisClient, channel) {
    socket.on('sendOpenedBubble', async (data = {}, ack) => {
        const uuid = data.gameUUID;
        if (!uuid || data.bubbleId === undefined || data.bubbleId === null) {
            return reply(ack, {ok: false, reason: 'badRequest'});
        }
        try {
            const result = await withGameLock(uuid, async () => {
                const pointer = await getActionPointer(redisClient, uuid);
                const refuse = reason => ({ok: false, reason, actionId: pointer});
                if (!await isActive(redisClient, uuid) || await getPaused(redisClient, uuid) ||
                    (await getUserPaused(redisClient, uuid)).paused || await isDebugGame(redisClient, uuid)) return refuse('notPlayable');
                if (data.actionId !== undefined && data.actionId !== null && Number(data.actionId) !== pointer) return refuse('stale');
                if (!socket.data?.userId) return refuse('notAPlayer');
                const auth = await handleUserAuthentication(io, data, socket, redisClient);
                if (!auth) return refuse('notAPlayer');
                const current = await getCurrentGamePlayer(redisClient, uuid);
                if (!current || current.type === 'Bot' || Number(auth.UserId) !== current.id) return refuse('notYourTurn');
                const points = current.actionPoints ?? 2;
                const lastAction = await getAction(redisClient, uuid, pointer);
                if (!validateMove(data.bubbleId, lastAction, points)) return refuse('invalidMove');
                const bubbleId = Number(data.bubbleId);
                const area = await getGameArea(redisClient, uuid);
                // openedBy is kept with matched pairs so clients can colour them after a reconnect.
                const bubble = {bubbleId, bubbleImg: area[bubbleId], openedBy: {type: current.type, id: current.id}};
                const action = {
                    openBubbles: [...lastAction.openBubbles], requestedBubbles: bubble,
                    sender: current, serverTime: new Date().toISOString()
                };
                await redisClient.hSet(`Game:${uuid}`, 'LastMoveAt', String(Date.now()));
                await redisClient.hDel(`Game:${uuid}`, timeoutStreakField(current.id));
                current.actionPoints = points - 1;
                let miss = false;
                if (points === 1) {
                    miss = lastAction.requestedBubbles.bubbleImg !== bubble.bubbleImg;
                    if (!miss) {
                        action.openBubbles.push(lastAction.requestedBubbles, bubble);
                        current.actionPoints = 2;
                    }
                    action.requestedBubbles = {};
                }
                await setCurrentGamePlayer(redisClient, uuid, current);
                await setAction(redisClient, uuid, pointer + 1, action);
                await setActionPointer(redisClient, uuid, pointer + 1);
                const player = playerRef(current);
                await recordEvent(redisClient, uuid, {type: 'open', player, bubbleId, bubbleImg: bubble.bubbleImg});
                if (points === 1) {
                    const bubbles = [Number(lastAction.requestedBubbles.bubbleId), bubbleId];
                    await recordEvent(redisClient, uuid, {type: miss ? 'miss' : 'match', player, bubbles});
                }
                await emitOpenBubbles(io, uuid, bubbleId, bubble.bubbleImg);
                if (miss) {
                    await setPaused(redisClient, uuid, 'true');
                    await cancelTimer(redisClient, channel, uuid);
                    const next = await setNextPlayer(redisClient, uuid, auth);
                    io.to(uuid).emit('currentPlayer', next);
                    io.to(uuid).emit('timeRequested', 0);
                    // Closing a missed pair is also a state mutation and must use the same lock.
                    await scheduleTask(channel, {
                        gameUUID: uuid, type: 'closeBubbles', actionId: pointer + 1,
                        bubbles: [Number(lastAction.requestedBubbles.bubbleId), bubbleId]
                    }, 2000);
                }
                emitGameAction(io, uuid, action, lastAction.openBubbles.length);
                await finishIfComplete(io, redisClient, channel, uuid);
                return {ok: true, actionId: pointer + 1};
            });
            reply(ack, result);
        } catch (error) {
            emitSystemMessage(io, socket, error.message);
            reply(ack, {ok: false, reason: 'error', error: error.message});
        }
    });
}

// "debug end" in the chat: no more turn timers and every turn (humans included) is played by the bot
// logic as fast as possible, so the game reaches a real end quickly; used to collect test replays.
const DEBUG_COMMAND = /^\s*debug\s+end\s*$/i;

async function enableDebugMode(io, redisClient, channel, uuid, user) {
    await withGameLock(uuid, async () => {
        if (!await isActive(redisClient, uuid)) return;
        if (!await redisClient.hSetNX(`Game:${uuid}`, 'Debug', '1')) return;
        await recordEvent(redisClient, uuid, {type: 'debug', player: {type: 'Player', id: user.id}});
        await cancelTimer(redisClient, channel, uuid);
        await closeUnfinishedPick(io, redisClient, uuid);
        io.to(uuid).emit('debugMode', true);
        io.to(uuid).emit('timeRequested', 0);
        io.to(uuid).emit('receiveMessage', {
            message: `${user.username} turned on debug mode: every turn is played automatically until the end`,
            username: 'System'
        });
        await continueTurn(io, redisClient, channel, uuid);
    });
}

// Closes a first pick that has no second one (the turn ends early: leaving, debug mode).
async function closeUnfinishedPick(io, redisClient, uuid) {
    const pointer = await getActionPointer(redisClient, uuid);
    const action = await getAction(redisClient, uuid, pointer);
    if (action?.requestedBubbles?.bubbleId == null) return;
    const bubbleId = Number(action.requestedBubbles.bubbleId);
    await emitCloseBubbles(io, uuid, bubbleId, bubbleId);
    action.requestedBubbles = {};
    await setAction(redisClient, uuid, pointer + 1, action);
    await setActionPointer(redisClient, uuid, pointer + 1);
    emitGameAction(io, uuid, action, action.openBubbles.length);
}

function chatMessage(io, socket, redisClient, channel) {
    socket.on('chatMessage', async (data = {}, ack) => {
        if (!data.gameUUID || typeof data.message !== 'string' || data.message.length < 1 || data.message.length > 64) {
            return reply(ack, {ok: false, reason: 'badRequest'});
        }
        try {
            // Read-only, so it does not take the game lock and is not delayed by bot turns.
            if (!await isActive(redisClient, data.gameUUID)) return reply(ack, {ok: false, reason: 'notPlayable'});
            const user = await socketUser(redisClient, socket);
            if (!user) return reply(ack, {ok: false, reason: 'notAPlayer'});
            const lobby = await getLobbyData(redisClient, data.gameUUID);
            if (!isActivePlayer(lobby, user.id)) {
                io.to(socket.id).emit('receiveMessage', {message: 'nobody hears you ;(', username: 'System'});
                return reply(ack, {ok: false, reason: 'notAPlayer'});
            }
            if (DEBUG_COMMAND.test(data.message)) {
                await enableDebugMode(io, redisClient, channel, data.gameUUID, user);
                return reply(ack, {ok: true});
            }
            await recordEvent(redisClient, data.gameUUID, {type: 'chat', player: {type: 'Player', id: user.id}, message: data.message});
            for (const id of await getGameWebSocketsFromRedis(redisClient, data.gameUUID)) {
                io.to(id).emit('receiveMessage', {message: data.message, username: user.username});
            }
            reply(ack, {ok: true});
        } catch (error) {
            emitSystemMessage(io, socket, error.message);
            reply(ack, {ok: false, reason: 'error', error: error.message});
        }
    });
}

// Latency shown next to the player. The answer is the ack; clients without one get a pong event.
function ping(socket, io) {
    socket.on('ping', ack => typeof ack === 'function' ? ack() : io.to(socket.id).emit('pong'));
}

function userPause(io, socket, redisClient, channel) {
    socket.on('userPause', async (data = {}, ack) => {
        if (!data.gameUUID || !socket.data?.userId) return reply(ack, {ok: false, reason: 'badRequest'});
        const uuid = data.gameUUID;
        try {
            const result = await withGameLock(uuid, async () => {
                if (!await isActive(redisClient, uuid) || await isDebugGame(redisClient, uuid)) return {ok: false, reason: 'notPlayable'};
                const auth = await handleUserAuthentication(io, data, socket, redisClient);
                if (!auth) return {ok: false, reason: 'notAPlayer'};
                const paused = (await getUserPaused(redisClient, uuid)).paused;
                const key = `Game:${uuid}`;
                if (!paused) {
                    // Wait until a turn is playable (initial readiness / pair animation / bot).
                    if (await getPaused(redisClient, uuid)) return {ok: false, reason: 'notPlayable'};
                    const field = `GameUserPausedAt:${auth.UserId}`;
                    const last = Number(await redisClient.hGet(key, field));
                    if (last && Date.now() - last < 300000) throw new Error('Cannot pause again within 5 minutes');
                    await redisClient.hSet(key, 'PausedRemaining', String(await getRemainingTime(redisClient, uuid)));
                    await cancelTimer(redisClient, channel, uuid);
                    await redisClient.hSet(key, field, String(Date.now()));
                } else {
                    const remaining = Number(await redisClient.hGet(key, 'PausedRemaining'));
                    await setTimer(channel, redisClient, uuid, remaining);
                    io.to(uuid).emit('timeRequested', remaining);
                }
                await setUserPaused(redisClient, uuid, paused ? 'false' : 'true');
                await recordEvent(redisClient, uuid, {type: paused ? 'resume' : 'pause', player: {type: 'Player', id: Number(auth.UserId)}});
                io.to(uuid).emit('isPaused', await getUserPaused(redisClient, uuid));
                return {ok: true, paused: !paused};
            });
            reply(ack, result);
        } catch (error) {
            emitSystemMessage(io, socket, error.message);
            reply(ack, {ok: false, reason: 'error', error: error.message});
        }
    });
}

// A player leaves the game early (GG, WP / Tab on the client). They keep their seat in the list but
// turns skip them; when no human player is left, the game ends.
function leaveGame(io, socket, redisClient, channel) {
    socket.on('leaveGame', async (data = {}, ack) => {
        const uuid = data.gameUUID;
        if (!uuid || !socket.data?.userId) return reply(ack, {ok: false, reason: 'badRequest'});
        try {
            await withGameLock(uuid, async () => {
                if (!await isActive(redisClient, uuid)) return;
                const auth = await handleUserAuthentication(io, data, socket, redisClient);
                if (!auth) return;
                const userId = Number(auth.UserId);
                await recordEvent(redisClient, uuid, {type: 'leave', player: {type: 'Player', id: userId}});
                const current = await getCurrentGamePlayer(redisClient, uuid);
                const wasCurrent = current && current.type !== 'Bot' && current.id === userId;

                const lobby = await getLobbyData(redisClient, uuid);
                lobby.leftPlayers = [...new Set([...(lobby.leftPlayers || []), userId])];
                lobby.userWS = (lobby.userWS || []).filter(user => user.id !== userId);
                await redisClient.hSet(`Game:${uuid}`, 'LobbyData', JSON.stringify(lobby));
                await setStatusById(userId, 'REGISTERED', postgresConfig);
                if (await redisClient.get(`UserGame:${userId}`) === uuid) await redisClient.del(`UserGame:${userId}`);

                const user = await getUserFromRedisByUserId(redisClient, userId);
                io.to(socket.id).emit('leftGame');

                if (lobby.players.every(id => lobby.leftPlayers.includes(id))) {
                    io.to(uuid).emit('receiveMessage', {message: `${user.username} left the game`, username: 'System'});
                    await endGame(io, redisClient, channel, uuid, 'abandoned');
                    return;
                }
                // Other people still play: a bot takes the seat so the game keeps all its players.
                const substitute = await addSubstitute(io, redisClient, uuid, userId, user, 'leave');
                const players = await getGamePlayers(redisClient, uuid);
                if (!wasCurrent) return;

                // Close the leaver's unfinished first pick; the bot plays the rest of the turn.
                await cancelTimer(redisClient, channel, uuid);
                await closeUnfinishedPick(io, redisClient, uuid);
                const next = players.find(player => player.type === 'Bot' && player.id === substitute.id);
                await setCurrentGamePlayer(redisClient, uuid, next);
                await recordEvent(redisClient, uuid, {type: 'turn', player: playerRef(next)});
                io.to(uuid).emit('currentPlayer', next);
                await continueTurn(io, redisClient, channel, uuid);
            });
            // The client also learns it from leftGame; the ack lets it stop waiting either way.
            reply(ack, {ok: true});
        } catch (error) {
            emitSystemMessage(io, socket, error.message);
            reply(ack, {ok: false, reason: 'error', error: error.message});
        }
    });
}

module.exports = {joinServer, disconnectServer, openedBubble, chatMessage, ping, userPause, leaveGame, listenForExpiredMessages, listenForTaskMessages, setupRabbitMQ};
