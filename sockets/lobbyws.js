const logger = require('../utils/logger');
const {withGameLock} = require("../utils/gameLock");
const {postgresConfig} = require("../config/config");
const {setStatusById, getStatusById} = require("../utils/getPostgresqlUserData");
const {randomUUID, randomBytes} = require('node:crypto');
const {generateArea} = require('../gameLogic/areaGenerator')
const {
    emitSystemMessage,
    fetchLobbyDataAndPlayers,
    emitPlayerListToLobby,
    checkLobbyProperties,
    setLobbyPlayersData,
    setUserSocket,
    getLobbyFromWsSocket,
    getLobbyUUID
} = require("../utils/getLobbyData");
const {socketUser, reply} = require("../utils/socketAuth");


// Lobby ids are random and only createLobby makes one. The MMR band is a separate field, so a
// predictable "<username>#..." link cannot reserve or take over somebody else's lobby.
const LOBBY_ID_ALPHABET = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ234567';

function randomLobbyId() {
    const bytes = randomBytes(10);
    let id = '';
    for (let i = 0; i < 10; i++) id += LOBBY_ID_ALPHABET[bytes[i] % LOBBY_ID_ALPHABET.length];
    return id;
}

function mmrRangeFor(user) {
    const mmr = Number(user.mmr) || 0;
    return `${Math.max(0, mmr - 1000)}-${mmr + 1000}`;
}

function adminIdOf(lobbyData, players) {
    if (lobbyData?.Admin) return Number(lobbyData.Admin);
    const admin = players.find(player => player.type === "Admin");
    return admin ? admin.id : null;
}

function isAdmin(lobbyData, userId) {
    const adminId = adminIdOf(lobbyData, lobbiesPlayers(lobbyData));
    return adminId !== null && adminId === userId;
}

function lobbiesPlayers(lobbyData) {
    try {
        return JSON.parse(lobbyData?.Players || '[]');
    } catch {
        return [];
    }
}

function createLobby(io, socket, redisClient) {
    socket.on('createLobby', async (data = {}, ack) => {
        try {
            const user = await socketUser(redisClient, socket, {refresh: true});
            if (!user) throw new Error('Sign in to create a lobby');
            if (user.locked) throw new Error('Account is banned');
            const active = await redisClient.get(`UserGame:${user.id}`);
            if (active && await redisClient.exists(`Game:${active}`)
                && !await redisClient.hGet(`Game:${active}`, 'GameOver')) {
                io.to(socket.id).emit('activeGame', {uuid: active});
                return reply(ack, {ok: false, reason: 'activeGame', uuid: active});
            }
            if (active) await redisClient.del(`UserGame:${user.id}`);

            let lobbyId;
            // One create per user at a time; the pointer lets /create-lobby reopen the same lobby.
            await withGameLock(`lobby-create:${user.id}`, async () => {
                const remembered = await redisClient.get(`UserLobby:${user.id}`);
                if (remembered) {
                    const existing = await fetchLobbyDataAndPlayers(redisClient, remembered);
                    if (existing.players.length && adminIdOf(existing.lobbyData, existing.players) === user.id) {
                        lobbyId = remembered;
                    } else {
                        await redisClient.del(`UserLobby:${user.id}`);
                    }
                }
                if (!lobbyId) {
                    do {
                        lobbyId = randomLobbyId();
                        const taken = await fetchLobbyDataAndPlayers(redisClient, lobbyId);
                        if (!taken.players.length && !taken.lobbyData.Admin) break;
                    } while (true);
                    await redisClient.hSet(`Lobby:${lobbyId}`, {
                        Admin: String(user.id),
                        MmrRange: mmrRangeFor(user),
                        Players: JSON.stringify([{
                            id: user.id, mmr: user.mmr, username: user.username, type: "Admin", ws: socket.id
                        }])
                    });
                    await redisClient.expire(`Lobby:${lobbyId}`, 3600);
                }
                await redisClient.set(`UserLobby:${user.id}`, lobbyId, {EX: 3600});
            });

            await withGameLock(`lobby:${lobbyId}`, async () => {
                const current = await fetchLobbyDataAndPlayers(redisClient, lobbyId);
                const owner = current.players.find(player => player.id === user.id);
                if (owner) {
                    owner.ws = socket.id;
                    owner.type = "Admin";
                }
                if (!current.lobbyData.MmrRange) {
                    await redisClient.hSet(`Lobby:${lobbyId}`, 'MmrRange', mmrRangeFor(user));
                }
                await setLobbyPlayersData(redisClient, lobbyId, current.players);
                await socket.join(lobbyId);
                await setUserSocket(redisClient, socket.id, lobbyId);
                await emitPlayerListToLobby(io, redisClient, lobbyId);
            });
            io.to(socket.id).emit('lobbyCreated', {lobbyID: lobbyId});
            reply(ack, {ok: true, lobbyID: lobbyId});
        } catch (ex) {
            emitSystemMessage(io, socket, ex.message);
            reply(ack, {ok: false, error: ex.message});
        }
    });
}


function join(io, socket, redisClient) {
    socket.on('join', async (data = {}) => {
        let lobbyId = data.lobbyID;

        if (lobbyId === undefined) {
            return;
        }

        try {
            await withGameLock(`lobby:${lobbyId}`, async () => {
                let lobbyData = await fetchLobbyDataAndPlayers(redisClient, lobbyId);

                if (data.type === "Bot") {
                    if (adminIdOf(lobbyData.lobbyData, lobbyData.players) === null || !lobbyData.players.length) {
                        throw new Error('Lobby not found');
                    }
                    const admin = await socketUser(redisClient, socket, {refresh: true});
                    if (!admin) throw new Error('Sign in to manage the lobby');
                    if (admin.locked) throw new Error('Account is banned');
                    if (!isAdmin(lobbyData.lobbyData, admin.id)) {
                        throw new Error("Only the lobby admin can add bots");
                    }
                    if (lobbyData.players.length < 4) {
                        let lobbyProperties = checkLobbyProperties(lobbyData.players);
                        let botId = lobbyProperties.bots.length;

                        lobbyData.players.push({
                            id: `bot-${botId}`,
                            mmr: 0,
                            username: `Bot${botId}`,
                            type: "Bot",
                            lastSuccessfulAttempt: 0
                        })

                        await setLobbyPlayersData(redisClient, lobbyId, lobbyData.players)
                        await emitPlayerListToLobby(io, redisClient, lobbyId);
                        return;
                    }
                    throw new Error("Lobby is full");
                }

                let currentUser = await socketUser(redisClient, socket, {refresh: true});
                if (!currentUser) throw new Error('Sign in to join a lobby');
                if (currentUser.locked) throw new Error('Account is banned');

                if (!currentUser.id) {
                    throw new Error("Not able to parse user-id");
                }

                const existingUUID = await getLobbyUUID(redisClient, lobbyId);
                if (existingUUID) {
                    const game = JSON.parse(existingUUID);
                    if (await redisClient.exists(`Game:${game.uuid}`) &&
                        !await redisClient.hGet(`Game:${game.uuid}`, 'GameOver')) {
                        if (!lobbyData.players.some(player => player.id === currentUser.id)) throw new Error("Lobby is full");
                        io.to(socket.id).emit('gameUUID', game);
                        return;
                    }
                    await redisClient.hDel(`Lobby:${lobbyId}`, 'UUID');
                }
                let currentStatus = await getStatusById(currentUser.id, postgresConfig);

                if (currentStatus === "IN_GAME") {
                    const uuid = await redisClient.get(`UserGame:${currentUser.id}`);
                    if (uuid && await redisClient.exists(`Game:${uuid}`) &&
                        !await redisClient.hGet(`Game:${uuid}`, 'GameOver')) {
                        // The client offers a way back to the running game instead of an error.
                        io.to(socket.id).emit('activeGame', {uuid});
                        return;
                    }
                    await setStatusById(currentUser.id, "REGISTERED", postgresConfig);
                }

                const adminId = adminIdOf(lobbyData.lobbyData, lobbyData.players);
                if (adminId === null || !lobbyData.players.length) {
                    // Only createLobby may create a lobby; a shareable link cannot reserve one.
                    throw new Error('Lobby not found');
                }
                if (await redisClient.hGet(`Matchmaking:${currentUser.id}`, 'socket')) {
                    throw new Error('Cancel the search before joining a lobby');
                }
                const storedAdmin = lobbyData.players.find(player => player.id === adminId);
                if (storedAdmin) storedAdmin.type = "Admin";

                const existingPlayerIndex = lobbyData.players.findIndex(player => player.id === currentUser.id);

                if (existingPlayerIndex === -1) {
                    if (lobbyData.players.length >= 4) throw new Error("Lobby is full");

                    lobbyData.players.push({
                        id: currentUser.id,
                        mmr: currentUser.mmr,
                        username: currentUser.username,
                        type: adminId === currentUser.id ? "Admin" : "Player",
                        ws: socket.id
                    });
                } else {
                    let oldWebsocketId = lobbyData.players[existingPlayerIndex].ws;
                    io.to(oldWebsocketId).emit("userExist");
                    await redisClient.del(`Socket:${oldWebsocketId}`);
                    lobbyData.players[existingPlayerIndex].ws = socket.id;
                    lobbyData.players[existingPlayerIndex].type =
                        adminId === currentUser.id ? "Admin" : "Player";
                }

                await socket.join(lobbyId);
                await setLobbyPlayersData(redisClient, lobbyId, lobbyData.players)
                await setUserSocket(redisClient, socket.id, lobbyId)
                await emitPlayerListToLobby(io, redisClient, lobbyId);
            });
        } catch (ex) {
            emitSystemMessage(io, socket, ex.message);
        }
    });
}

function disconnectLobby(io, socket, redisClient) {
    socket.on('disconnect', async () => {
        try {
            const lobbyId = await getLobbyFromWsSocket(socket.id, redisClient);
            if (!lobbyId) return;
            const {players} = await fetchLobbyDataAndPlayers(redisClient, lobbyId);
            const player = players.find(player => player.ws === socket.id);
            await redisClient.del(`Socket:${socket.id}`);
            if (!player) return;
            setTimeout(() => withGameLock(`lobby:${lobbyId}`, async () => {
                const lobby = await fetchLobbyDataAndPlayers(redisClient, lobbyId);
                const current = lobby.players.find(item => item.id === player.id);
                if (!current || current.ws !== socket.id) return;
                const remaining = lobby.players.filter(item => item.id !== player.id);
                const properties = checkLobbyProperties(remaining);
                if (!properties.hasPlayers || properties.hasNoRealPlayersOrAdmin || properties.hasNoAdmin) {
                    io.to(lobbyId).emit('lobbyRemoved');
                    await redisClient.del(`Lobby:${lobbyId}`);
                } else {
                    await setLobbyPlayersData(redisClient, lobbyId, remaining);
                    await emitPlayerListToLobby(io, redisClient, lobbyId);
                }
            }).catch(error => logger.error({err: error}, 'Error handling lobby disconnect:')), 10000).unref();
        } catch (error) {
            logger.error({err: error}, 'Error handling lobby disconnect:');
        }
    });
}

function generateGame(io, socket, redisClient) {
    socket.on('generateGame', async (data = {}) => {
        try {
            let currentUser = await socketUser(redisClient, socket, {refresh: true});
            if (!currentUser) throw new Error('Sign in to join a lobby');
            if (currentUser.locked) throw new Error('Account is banned');
            let lobbyId = await getLobbyFromWsSocket(socket.id, redisClient);

            if (lobbyId == null) {
                throw new Error("Not able to parse lobby-id");
            }

            await withGameLock(`lobby:${lobbyId}`, async () => {
                let lobbyData = await fetchLobbyDataAndPlayers(redisClient, lobbyId);

                let existingPlayerIndex = lobbyData.players.findIndex(player => player.id === currentUser.id);

                if (existingPlayerIndex === -1) {
                    throw new Error("You are not a player of the lobby");
                }

                if (!isAdmin(lobbyData.lobbyData, currentUser.id)) {
                    throw new Error("Only the lobby admin can start the game");
                }
                let lobbyProperties = checkLobbyProperties(lobbyData.players);

                if (!lobbyProperties.isFull) {
                    throw new Error("In the lobby supposed to be only 4 players")
                }

                let lobbyUUID = await getLobbyUUID(redisClient, lobbyId);

                if (lobbyUUID !== null) {
                    throw new Error("Game is already created");
                }

                let uuid = randomUUID();

                await redisClient.hSet(`Lobby:${lobbyId}`, 'UUID', JSON.stringify({
                    uuid: uuid,
                }));

                await redisClient.hSet(`Game:${uuid}`, "LobbyData", JSON.stringify({
                    players: lobbyProperties.realPlayersOrAdminIds,
                    bots: lobbyProperties.bots,
                    readyPlayers: 0,
                    lobbyId: lobbyId
                }));

                await redisClient.hSet(`Game:${uuid}`, "GameArea", JSON.stringify(generateArea()));
                await redisClient.hSet(`Game:${uuid}`, `LastActionId`, 0);
                await redisClient.hSet(`Game:${uuid}`, `Action:0`, JSON.stringify({
                    "openBubbles": [],
                    "requestedBubbles": {},
                    "sender": {},
                    "serverTime": new Date().toISOString()
                }));

                await redisClient.hSet(`Game:${uuid}`, `GamePaused`, 'true');
                await redisClient.hSet(`Game:${uuid}`, 'LastMoveAt', String(Date.now()));

                await redisClient.expire(`Game:${uuid}`, 6 * 60 * 60);


                for (const it of lobbyProperties.realPlayersOrAdminIds) {
                    await redisClient.set(`UserGame:${it}`, uuid, {EX: 6 * 60 * 60});
                    await setStatusById(it, "IN_GAME", postgresConfig);
                }
                io.to(lobbyId).emit("gameUUID", {uuid});
            });
        } catch (ex) {
            let data = JSON.stringify({
                message: ex.message
            });
            io.to(socket.id).emit("systemMessage", data);
        }
    });
}

module.exports = {joinLobby: join, createLobby, disconnectLobby, generateGame}
