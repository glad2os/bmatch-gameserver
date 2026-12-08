const express = require('express');
const redis = require('redis');
const cors = require("cors");
const fs = require('fs');
const path = require('path');
const {redisConfig, rabbitMQConfig, postgresConfig, corsOrigins} = require("./config/config");
const {ensureReplayTable} = require("./utils/replayStore");
const {startLobbyServer} = require('./servers/lobbyServer');
const {startGameServer} = require('./servers/gameServer');
const {connect} = require("amqplib");

const app = express();

const useTLS = process.env.USE_TLS === 'true';

let options = {};

if (useTLS) {
    const tlsCertPath = path.join(__dirname, 'tls', process.env.TLS_CERT_FILE || 'dev-cert.crt');
    const tlsKeyPath = path.join(__dirname, 'tls', process.env.TLS_KEY_FILE || 'dev-key.key');
    options.key = fs.readFileSync(tlsKeyPath);
    options.cert = fs.readFileSync(tlsCertPath);
}

let redisClient;

const initializeServices = async () => {
    redisClient = redis.createClient({
        url: `redis://${redisConfig.host}:${redisConfig.port}/`,
    });

    redisClient.on('error', err => console.log('Redis Client Error', err));
    await redisClient.connect();

    await ensureReplayTable(postgresConfig);

    const rabbitMQConnection  = await connect(`amqp://${rabbitMQConfig.user}:${rabbitMQConfig.pass}@${rabbitMQConfig.host}:${rabbitMQConfig.port}`);
    const rabbitMQChannel  = await rabbitMQConnection.createChannel();
    console.log(`Connected to RabbitMQ at ${rabbitMQConfig.host}:${rabbitMQConfig.port}`)

    startLobbyServer(app, options, redisClient);
    await startGameServer(app, options, redisClient, rabbitMQChannel);
}

initializeServices().catch(err => {
    console.error("Failed to initialize services:", err);
    process.exit(1);
});

app.use(express.json());
app.use(express.urlencoded({extended: false}));
app.use(cors({
    origin: corsOrigins,
    credentials: true
}));

app.get('/health', (req, res) => {
    res.send("Server is running");
});

