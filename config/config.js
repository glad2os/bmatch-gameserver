const env = process.env;

const DEFAULT_JWT_TOKEN = 'YourSecretKeyShouldBeVerySecureAndNotPublic';
const DEFAULT_DB_PASSWORD = 'newpassword';

/**
 * In production the development defaults must not be used: a JWT signed with
 * DEFAULT_JWT_TOKEN can be forged, and the default database and RabbitMQ
 * passwords are public knowledge. Fail at startup instead of serving insecurely.
 */
const validateProductionSecrets = (source) => {
    if (source.NODE_ENV !== 'production') return;

    const insecure = [];
    if (!source.JWT_TOKEN || source.JWT_TOKEN === DEFAULT_JWT_TOKEN) insecure.push('JWT_TOKEN');
    if (!source.POSTGRES_PASSWORD || source.POSTGRES_PASSWORD === DEFAULT_DB_PASSWORD) insecure.push('POSTGRES_PASSWORD');
    if (!source.RABBITMQ_PASSWORD || source.RABBITMQ_PASSWORD === DEFAULT_DB_PASSWORD) insecure.push('RABBITMQ_PASSWORD');

    if (insecure.length) {
        throw new Error(`NODE_ENV=production requires explicit values for: ${insecure.join(', ')} (development defaults are in use)`);
    }
};

validateProductionSecrets(env);

const JWTToken = env.JWT_TOKEN || DEFAULT_JWT_TOKEN;

/**
 * Browser origins allowed to open the socket and REST endpoints. Comma-separated
 * CORS_ORIGINS overrides the defaults, matching the gateway's bmatch.cors.origins.
 * Credentials are sent as the JWT in the handshake, so a wildcard is usable too.
 */
const parseCorsOrigins = (value) => value.split(',')
    .map(origin => origin.trim())
    .filter(origin => origin.length > 0);

const corsOrigins = parseCorsOrigins(env.CORS_ORIGINS
    || (env.NODE_ENV === 'production'
        ? 'https://bubblematch.io,http://bubblematch.io'
        : 'http://localhost:5173,http://127.0.0.1:5173'));

// A game with no human move for this long is treated as abandoned and ended on the next turn timeout.
const idleGameTimeoutMs = Number(env.GAME_IDLE_TIMEOUT_SECONDS || 300) * 1000;

// Consecutive turn timeouts of one player after which a bot takes the seat (the player may return).
const turnTimeoutsBeforeBot = Math.max(1, Number(env.TURN_TIMEOUTS_BEFORE_BOT || 2));

// Quick-play bands: start narrow and widen while a player waits; after botFillMs bots complete
// a table so nobody waits forever.
const matchmaking = {
    windowBase: Number(env.MATCH_WINDOW_BASE || 100),
    windowGrowthPerSecond: Number(env.MATCH_WINDOW_GROWTH || 50),
    botFillMs: Number(env.MATCH_BOT_FILL_SECONDS || 30) * 1000,
    intervalMs: 2000
};

const postgresConfig = {
    host: env.POSTGRES_HOST || 'localhost',
    port: Number(env.POSTGRES_PORT || 5432),
    user: env.POSTGRES_USER || 'bmatch',
    password: env.POSTGRES_PASSWORD || DEFAULT_DB_PASSWORD,
    database: env.POSTGRES_DB || 'bmatch'
};

const redisConfig = {
    host: env.REDIS_HOST || 'localhost',
    port: Number(env.REDIS_PORT || 6379)
};

const rabbitMQConfig = {
    host: env.RABBITMQ_HOST || 'localhost',
    port: Number(env.RABBITMQ_PORT || 5672),
    user: env.RABBITMQ_USER || 'bmatch',
    pass: env.RABBITMQ_PASSWORD || DEFAULT_DB_PASSWORD
};

module.exports = {
    postgresConfig,
    redisConfig,
    rabbitMQConfig,
    JWTToken,
    idleGameTimeoutMs,
    turnTimeoutsBeforeBot,
    matchmaking,
    validateProductionSecrets,
    parseCorsOrigins,
    corsOrigins,
    DEFAULT_JWT_TOKEN,
    DEFAULT_DB_PASSWORD
};
