const logger = require('./utils/logger');
const https = require('https');
const http = require('http');
const { Server } = require("socket.io");
const {socketAuth} = require('../utils/socketAuth');
const {rateLimit} = require('../utils/rateLimit');
const {findGame, startMatchmaking} = require('../sockets/matchmaking');
const {corsOrigins} = require('../config/config');
const {joinServer, disconnectServer, openedBubble, chatMessage, ping, initExpirationSubscriber, userPause, leaveGame,
    setupRabbitMQ, listenForExpiredMessages, listenForTaskMessages
} = require("../sockets/gamews");

const useTLS = process.env.USE_TLS === 'true';

async function startGameServer(app, options, redisClient, rabbitMQChannel, adapter) {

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
    io.use(socketAuth);
    io.use(rateLimit);

    io.on('connection', async socket => {
        joinServer(io, socket, redisClient, rabbitMQChannel);
        disconnectServer(io, socket, redisClient);
        openedBubble(io, socket, redisClient, rabbitMQChannel);
        chatMessage(io, socket, redisClient, rabbitMQChannel);
        ping(socket, io);
        userPause(io, socket, redisClient, rabbitMQChannel);
        leaveGame(io, socket, redisClient, rabbitMQChannel);
        findGame(io, socket, redisClient);
    });

    await setupRabbitMQ(rabbitMQChannel);
    await listenForExpiredMessages(io, redisClient, rabbitMQChannel);
    await listenForTaskMessages(io, redisClient, rabbitMQChannel);
    startMatchmaking(io, redisClient);

    server.listen(8005, () => {
        logger.info("Game Socket.IO server is running on 8005");
    });
    return {server, io};
}

module.exports = { startGameServer };
