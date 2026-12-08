const pino = require('pino');

// JSON lines to stdout; the orchestrator ships them. LOG_LEVEL lowers noise in development.
module.exports = pino({
    level: process.env.LOG_LEVEL || 'info',
    base: {service: 'gameserver'}
});
