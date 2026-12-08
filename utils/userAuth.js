const {
    linkUserWithWebSocket,
    getLobbyData,
    updateUsersWSAtLobbyData,
    addGameWebSocketsToRedis, addGameWebSocketsGuestsToRedis, isActivePlayer
} = require("./getGameData");
const {getCachedUserProfile} = require("./userProfileCache");
const {setStatusById} = require("./getPostgresqlUserData");
const {postgresConfig} = require("../config/config");

// Binds the socket to its seat using the user id that socketAuth verified at handshake time.
// Called on every join, so it must be idempotent: a reconnect with a fresh access token is still
// the same player, and readyPlayers is the number of distinct players rather than of connections.
async function handleUserAuthentication(io, data, socket, redisClient) {
    const userId = socket.data?.userId;
    if (!userId) return false;

    const user = await getCachedUserProfile(redisClient, userId);
    await linkUserWithWebSocket(redisClient, data.gameUUID, socket.id);

    const lobbyData = await getLobbyData(redisClient, data.gameUUID);
    if (!isActivePlayer(lobbyData, user.id)) {
        // Spectators and guests can watch but do not fill a seat.
        await addGameWebSocketsGuestsToRedis(redisClient, data.gameUUID, socket.id);
        return false;
    }

    await updateUsersWSAtLobbyData(redisClient, lobbyData, user, socket.id, data.gameUUID);
    await addGameWebSocketsToRedis(redisClient, data.gameUUID, socket.id);
    await setStatusById(user.id, "IN_GAME", postgresConfig).catch(() => {});

    return {UUID: data.gameUUID, Socket: socket.id, UserId: user.id};
}

module.exports = {
    handleUserAuthentication
}
