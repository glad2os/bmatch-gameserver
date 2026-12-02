const env = process.env;

const JWTToken = env.JWT_TOKEN || 'YourSecretKeyShouldBeVerySecureAndNotPublic';

// A game with no human move for this long is treated as abandoned and ended on the next turn timeout.
const idleGameTimeoutMs = Number(env.GAME_IDLE_TIMEOUT_SECONDS || 300) * 1000;

const postgresConfig = {
    host: env.POSTGRES_HOST || 'localhost',
    port: Number(env.POSTGRES_PORT || 5432),
    user: env.POSTGRES_USER || 'bmatch',
    password: env.POSTGRES_PASSWORD || 'newpassword',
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
    pass: env.RABBITMQ_PASSWORD || 'newpassword'
};

module.exports = {postgresConfig, redisConfig, rabbitMQConfig, JWTToken, idleGameTimeoutMs};
