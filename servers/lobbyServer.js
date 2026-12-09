const logger = require('../utils/logger');
const https = require('https');
const { Server } = require("socket.io");
const {socketAuth} = require('../utils/socketAuth');
const {rateLimit} = require('../utils/rateLimit');
const {findGame, startMatchmaking} = require('../sockets/matchmaking');
const {corsOrigins} = require('../config/config');
const { joinLobby, createLobby, disconnectLobby, generateGame } = require("./../sockets/lobbyws");
const http = require("http");
const useTLS = process.env.USE_TLS === 'true';

function startLobbyServer(app, options, redisClient, adapter) {
    const server = useTLS
        ? https.createServer(options, app)
        : http.createServer(app);

    const io = new Server(server, {
        path: "/socket.io",
        cors: {
            origin: corsOrigins,
            credentials: true,
            methods: ["GET", "POST"]
        }
    });

    if (adapter) io.adapter(adapter);

    // The JWT comes once, with the handshake; handlers read it from socket.data.
    io.use((socket, next) => socketAuth(socket, next, redisClient));
    io.use(rateLimit);

    io.on('connection', socket => {
        if (socket.data?.userId) socket.join(`user:${socket.data.userId}`);
        joinLobby(io, socket, redisClient);
        createLobby(io, socket, redisClient);
        disconnectLobby(io, socket, redisClient);
        generateGame(io, socket, redisClient);
        findGame(io, socket, redisClient);
    });

    startMatchmaking(io, redisClient);
    server.listen(8004, () => {
        logger.info("Lobby Socket.IO server is running on 8004");
    });
    return {server, io};
}

module.exports = { startLobbyServer };
