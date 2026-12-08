const logger = require('../utils/logger');
const {withGameLock} = require("../utils/gameLock");
const {postgresConfig} = require("../config/config");
const {setStatusById, getStatusById} = require("../utils/getPostgresqlUserData");
const {randomUUID} = require('node:crypto');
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
const {socketUser} = require("../utils/socketAuth");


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
                    const admin = await socketUser(redisClient, socket);
                    if (!admin) throw new Error('Sign in to manage the lobby');
                    if (!lobbyData.players.some(player => player.id === admin.id && player.type === "Admin")) {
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

                let currentUser = await socketUser(redisClient, socket);
                if (!currentUser) throw new Error('Sign in to join a lobby');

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

                const existingPlayerIndex = lobbyData.players.findIndex(player => player.id === currentUser.id);

                if (existingPlayerIndex === -1) {
                    if (lobbyData.players.length >= 4) throw new Error("Lobby is full");
                    let playerType = lobbyId.split('#')[0] === currentUser.username ? "Admin" : "Player";

                    lobbyData.players.push({
                        id: currentUser.id,
                        mmr: currentUser.mmr,
                        username: currentUser.username,
                        type: playerType,
                        ws: socket.id
                    });
                } else {
                    let oldWebsocketId = lobbyData.players[existingPlayerIndex].ws;
                    io.to(oldWebsocketId).emit("userExist");
                    await redisClient.del(`Socket:${oldWebsocketId}`);
                    lobbyData.players[existingPlayerIndex].ws = socket.id;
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
            let currentUser = await socketUser(redisClient, socket);
                if (!currentUser) throw new Error('Sign in to join a lobby');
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

                if (lobbyData.players[existingPlayerIndex].type !== "Admin") {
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

module.exports = {joinLobby: join, disconnectLobby, generateGame}
