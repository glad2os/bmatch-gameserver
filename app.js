const logger = require('./utils/logger');
const express = require('express');
const http = require('http');
const redis = require('redis');
const cors = require("cors");
const fs = require('fs');
const path = require('path');
const {redisConfig, rabbitMQConfig, postgresConfig, corsOrigins} = require("./config/config");
const {ensureReplayTable} = require("./utils/replayStore");
const {startLobbyServer} = require('./servers/lobbyServer');
const {startGameServer} = require('./servers/gameServer');
const {configureGameLock, whenGameLocksIdle} = require('./utils/gameLock');
const {registry, configureMetrics, trackConnections, recordError} = require('./utils/metrics');
const {connect} = require("amqplib");
const {createAdapter} = require('@socket.io/redis-adapter');

const app = express();

// Metrics have their own port and are not published by Compose or ingress.
const metricsServer = http.createServer(async (req, res) => {
    if (req.url !== '/metrics') {
        res.writeHead(404).end();
        return;
    }
    res.writeHead(200, {'Content-Type': registry.contentType});
    res.end(await registry.metrics());
});

const useTLS = process.env.USE_TLS === 'true';

let options = {};

if (useTLS) {
    const tlsCertPath = path.join(__dirname, 'tls', process.env.TLS_CERT_FILE || 'dev-cert.crt');
    const tlsKeyPath = path.join(__dirname, 'tls', process.env.TLS_KEY_FILE || 'dev-key.key');
    options.key = fs.readFileSync(tlsKeyPath);
    options.cert = fs.readFileSync(tlsCertPath);
}

let redisClient;
let adapterPub;
let adapterSub;
let eventsSub;
let rabbitMQConnection;
let rabbitMQChannel;
const socketServers = [];
let shuttingDown = false;

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms).unref());

const initializeServices = async () => {
    redisClient = redis.createClient({
        url: `redis://${redisConfig.host}:${redisConfig.port}/`,
        // The client reconnects on its own; the cap keeps retries from flooding the log.
        reconnectStrategy: retries => Math.min(100 * retries, 3000),
    });

    redisClient.on('error', err => logger.error({err}, 'Redis client error'));
    await redisClient.connect();
    configureGameLock(redisClient);

    // Socket.IO broadcasts go through Redis so a room can span replicas. Separate prefixes keep
    // the lobby and game servers from receiving each other's packets.
    adapterPub = redisClient.duplicate();
    adapterSub = redisClient.duplicate();
    adapterPub.on('error', err => logger.error({err}, 'Socket adapter pub error'));
    adapterSub.on('error', err => logger.error({err}, 'Socket adapter sub error'));
    eventsSub = redisClient.duplicate();
    eventsSub.on('error', err => logger.error({err}, 'Session event subscriber error'));
    await Promise.all([adapterPub.connect(), adapterSub.connect(), eventsSub.connect()]);
    const lobbyAdapter = createAdapter(adapterPub, adapterSub, {key: 'bmatch-lobby'});
    const gameAdapter = createAdapter(adapterPub, adapterSub, {key: 'bmatch-game'});

    await ensureReplayTable(postgresConfig);

    rabbitMQConnection = await connect(`amqp://${rabbitMQConfig.user}:${rabbitMQConfig.pass}@${rabbitMQConfig.host}:${rabbitMQConfig.port}`);
    rabbitMQChannel = await rabbitMQConnection.createChannel();
    configureMetrics(redisClient, rabbitMQChannel);
    logger.info(`Connected to RabbitMQ at ${rabbitMQConfig.host}:${rabbitMQConfig.port}`)

    // Turn timers and follow-up tasks live in RabbitMQ; without it a replica is useless.
    // Exit so the orchestrator gives us a fresh process instead of a silent half-service.
    rabbitMQConnection.on('error', err => logger.error({err: err}, 'RabbitMQ connection error:'));
    rabbitMQConnection.on('close', () => {
        if (shuttingDown) return;
        logger.error('RabbitMQ connection closed');
        process.exit(1);
    });

    const lobby = startLobbyServer(app, options, redisClient, lobbyAdapter);
    trackConnections(lobby.io, 'lobby');
    socketServers.push(lobby);
    const game = await startGameServer(app, options, redisClient, rabbitMQChannel, gameAdapter);
    trackConnections(game.io, 'game');
    socketServers.push(game);

    // The gateway shares no session store with us: a ban, logout or password change arrives as a
    // pub/sub message. Every replica closes its own sockets for that user (Redis-adapter broadcasts
    // game state, not the closing itself).
    await eventsSub.subscribe('user.events', message => {
        let event;
        try {
            event = JSON.parse(message);
        } catch {
            return;
        }
        if (event?.userId == null) return;
        for (const {io} of socketServers) io.in(`user:${event.userId}`).disconnectSockets(true);
        logger.info({type: event.type, userId: event.userId}, 'Closed sockets for an invalidated session');
    });
}

const shutdown = async signal => {
    if (shuttingDown) return;
    shuttingDown = true;
    logger.info(`${signal} received, shutting down`);

    // Stop accepting connections, give in-flight locked actions a moment to finish.
    await Promise.allSettled(socketServers.map(({io}) => new Promise(resolve => io.close(resolve))));
    await Promise.race([whenGameLocksIdle(), sleep(10_000)]);

    await new Promise(resolve => rabbitMQConnection ? rabbitMQConnection.close(resolve) : resolve()).catch(logger.error);
    await new Promise(resolve => metricsServer.close(resolve));
    await Promise.allSettled([adapterPub?.quit(), adapterSub?.quit(), eventsSub?.quit(), redisClient?.quit()]
        .filter(Boolean));
    process.exit(0);
};

process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));

metricsServer.listen(Number(process.env.METRICS_PORT || 9100), '0.0.0.0', () => {
    logger.info(`Metrics server is running on ${process.env.METRICS_PORT || 9100}`);
});

initializeServices().catch(err => {
    logger.error({err}, "Failed to initialize services:");
    recordError('startup');
    process.exit(1);
});

app.use(express.json());
app.use(express.urlencoded({extended: false}));
app.use(cors({
    origin: corsOrigins,
    credentials: true
}));

app.get('/health', (req, res) => {
    if (shuttingDown) return res.status(503).send("Server is shutting down");
    res.send("Server is running");
});

