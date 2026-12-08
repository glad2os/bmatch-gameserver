const client = require('prom-client');

// Prometheus metrics on /metrics. Games are counted from Redis so the number is cluster-wide;
// queue depth comes from RabbitMQ itself.
const registry = new client.Registry();
client.collectDefaultMetrics({register: registry});
let redisClient;
let channel;

registry.registerMetric(new client.Gauge({
    name: 'bmatch_active_games',
    help: 'Games that have not ended yet',
    async collect() {
        if (!redisClient) return;
        const keys = await redisClient.keys('Game:*');
        this.set(new Set(keys.filter(key => /^Game:[^:]+$/.test(key))).size);
    }
}));

registry.registerMetric(new client.Gauge({
    name: 'bmatch_connections',
    help: 'Open sockets by server',
    labelNames: ['server']
}));

registry.registerMetric(new client.Histogram({
    name: 'bmatch_turn_seconds',
    help: 'Time from the previous action to the turn timeout',
    buckets: [1, 5, 10, 20, 30, 45, 60, 120],
    registers: [registry]
}));

registry.registerMetric(new client.Counter({
    name: 'bmatch_errors_total',
    help: 'Caught errors by source',
    labelNames: ['source']
}));

const queueGauge = new client.Gauge({
    name: 'bmatch_queue_messages',
    help: 'Ready messages in a queue',
    labelNames: ['queue'],
    async collect() {
        if (!channel) return;
        for (const queue of ['game_timer_fired', 'game_task_fired']) {
            try {
                const info = await channel.checkQueue(queue);
                this.set({queue}, info.messageCount);
            } catch {
                // RabbitMQ briefly unavailable; scrape again later.
            }
        }
    }
});
registry.registerMetric(queueGauge);

function configureMetrics(client, rabbitChannel) {
    redisClient = client;
    channel = rabbitChannel;
}

function trackConnections(io, server) {
    io.on('connection', socket => {
        registry.getSingleMetric('bmatch_connections').inc({server});
        socket.on('disconnect', () => registry.getSingleMetric('bmatch_connections').dec({server}));
    });
}

function observeTurn(seconds) {
    registry.getSingleMetric('bmatch_turn_seconds').observe(seconds);
}

function recordError(source) {
    registry.getSingleMetric('bmatch_errors_total').inc({source});
}

module.exports = {registry, configureMetrics, trackConnections, observeTurn, recordError};
