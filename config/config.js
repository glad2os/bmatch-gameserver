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

// A game with no human move for this long is treated as abandoned and ended on the next turn timeout.
const idleGameTimeoutMs = Number(env.GAME_IDLE_TIMEOUT_SECONDS || 300) * 1000;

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
    validateProductionSecrets,
    DEFAULT_JWT_TOKEN,
    DEFAULT_DB_PASSWORD
};
