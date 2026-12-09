const logger = require('../utils/logger');
const {setPaused, cancelTimer, getLobbyData, getGamePlayers, getGameArea, getUserFromRedisByUserId} = require("./getGameData");
const {postgresConfig} = require("../config/config");
const {setStatusById} = require("./getPostgresqlUserData");
const {eventsKey, recordEvent, readEvents} = require("./gameEvents");
const {saveReplay, summarize} = require("./replayStore");

// reason: 'completed' (all pairs found) is always saved as a replay and kept briefly for late
// clients. 'abandoned' (every human left, or nobody moved for too long) is saved too when a human
// made at least one move: leaving must not skip the rating of a game that was actually played.
async function endGame(io, redisClient, rabbitMQChannel, gameUUID, reason = 'completed') {
    const key = `Game:${gameUUID}`;
    if (!await redisClient.exists(key) || !await redisClient.hSetNX(key, 'GameOver', '1')) return;
    await setPaused(redisClient, gameUUID, 'true');
    await cancelTimer(redisClient, rabbitMQChannel, gameUUID);
    await recordEvent(redisClient, gameUUID, {type: 'end', reason});
    io.to(gameUUID).emit('gameOver', await gameOverSummary(redisClient, gameUUID, reason));
    const events = await readEvents(redisClient, gameUUID);
    const played = events.some(event => event.type === 'open' && event.player?.type === 'Player');
    const lobby = await getLobbyData(redisClient, gameUUID);
    for (const id of lobby.players) {
        try {
            await setStatusById(id, "REGISTERED", postgresConfig);
        } catch (error) {
            logger.error({err: error}, `Failed to reset status for user ${id}:`);
        }
        // Do not remove a mapping created by a subsequent game.
        if (await redisClient.get(`UserGame:${id}`) === gameUUID) {
            await redisClient.del(`UserGame:${id}`);
        }
    }

    if (reason !== 'completed' && !played) {
        await redisClient.del([key, `${key}:TimerStart`, `${key}:BotRunning`, eventsKey(gameUUID)]);
        return;
    }
    try {
        const replay = await buildReplay(redisClient, gameUUID, lobby);
        await saveReplay(postgresConfig, replay);
        // Analytics updates MMR from the event; debug games are not rated. An abandoned game that
        // had a human move goes through the same queue, so leaving does not dodge the rating.
        if (!replay.debug) {
            rabbitMQChannel.publish('game_events', 'game.completed',
                Buffer.from(JSON.stringify({gameUUID})), {persistent: true});
        }
    } catch (error) {
        logger.error({err: error}, `Failed to save the replay of game ${gameUUID}:`);
    }
    for (const gameKey of [key, `${key}:TimerStart`, eventsKey(gameUUID)]) {
        await redisClient.expire(gameKey, 600);
    }
}

// What clients show on the results screen: pairs per seat and the winners.
async function gameOverSummary(redisClient, gameUUID, reason) {
    try {
        const players = await getGamePlayers(redisClient, gameUUID);
        const {pairs, winners} = summarize(players, await readEvents(redisClient, gameUUID));
        const debug = await redisClient.hGet(`Game:${gameUUID}`, 'Debug') === '1';
        return {reason, debug, pairs, winners};
    } catch (error) {
        logger.error({err: error}, `Failed to summarize game ${gameUUID}:`);
        return {reason};
    }
}

async function buildReplay(redisClient, gameUUID, lobby) {
    const players = (await getGamePlayers(redisClient, gameUUID)).map(player => ({
        type: player.type, id: player.id, username: player.username, mmr: player.mmr, left: !!player.left,
        ...(player.emailVerified === false ? {emailVerified: false} : {}),
        ...(player.replaces ? {replaces: player.replaces} : {})
    }));
    // A seat covered by a bot is not in getGamePlayers as a person, but the person's moves (and the
    // rating they owe) are in the log. This includes both an explicit leave and a seat taken after
    // repeated timeouts: a player who did not come back is recorded as left, so analytics rates them
    // and applies the full-confidence loss rule.
    const coveredSeats = new Set(lobby.leftPlayers || []);
    for (const bot of lobby.bots || []) {
        if (bot.seatOf != null) coveredSeats.add(bot.seatOf);
    }
    for (const id of coveredSeats) {
        if (players.some(player => player.type === 'Player' && player.id === id)) continue;
        const profile = await getUserFromRedisByUserId(redisClient, id);
        players.push({
            type: 'Player', id, username: profile.username, mmr: profile.mmr, left: true,
            ...(profile.emailVerified === false ? {emailVerified: false} : {})
        });
    }
    const events = await readEvents(redisClient, gameUUID);
    const debug = await redisClient.hGet(`Game:${gameUUID}`, 'Debug') === '1';
    return {
        gameUUID,
        lobbyId: lobby.lobbyId,
        startedAt: events.find(event => event.type === 'start')?.t ?? events[0]?.t ?? Date.now(),
        finishedAt: Date.now(),
        players,
        board: await getGameArea(redisClient, gameUUID),
        events,
        summary: {...summarize(players, events), debug},
        debug
    };
}

module.exports = {endGame};
