const https = require('https');
const http = require('http');
const { Server } = require("socket.io");
const {socketAuth} = require('../utils/socketAuth');
const {joinServer, disconnectServer, openedBubble, chatMessage, ping, initExpirationSubscriber, userPause, leaveGame,
    setupRabbitMQ, listenForExpiredMessages
} = require("../sockets/gamews");

const useTLS = process.env.USE_TLS === 'true';

async function startGameServer(app, options, consul, redisClient, rabbitMQChannel) {

    const server = useTLS
        ? https.createServer(options, app)
        : http.createServer(app);

    const io = new Server(server, {
        path: "/socket.io",
        cors: {
            origin: '*',
            methods: ["GET", "POST"]
        }
    });

    // The JWT comes once, with the handshake; handlers read it from socket.data.
    io.use(socketAuth);

    io.on('connection', async socket => {
        joinServer(io, socket, consul, redisClient, rabbitMQChannel);
        disconnectServer(io, socket, redisClient, consul);
        openedBubble(io, socket, consul, redisClient, rabbitMQChannel);
        chatMessage(io, socket, consul, redisClient, rabbitMQChannel);
        ping(socket, io);
        userPause(io, socket, consul, redisClient, rabbitMQChannel);
        leaveGame(io, socket, consul, redisClient, rabbitMQChannel);
    });

    await setupRabbitMQ(rabbitMQChannel);
    await listenForExpiredMessages(io, redisClient, rabbitMQChannel, consul);

    server.listen(8005, () => {
        console.log("Game Socket.IO server is running on 8005");
    });
}

module.exports = { startGameServer };
