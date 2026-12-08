const {emitSystemMessage} = require('./getLobbyData');

// Per-socket sliding windows for the events a client can repeat. The names are the ones the
// handlers register; anything else passes through.
const LIMITS = {
    join: {max: 10, windowMs: 10_000},
    generateGame: {max: 3, windowMs: 10_000},
    findGame: {max: 5, windowMs: 10_000},
    sendOpenedBubble: {max: 15, windowMs: 5_000},
    chatMessage: {max: 5, windowMs: 5_000},
    userPause: {max: 2, windowMs: 5_000},
    leaveGame: {max: 3, windowMs: 10_000}
};

// socket.io packet middleware: an over-limit event is dropped, never forwarded to its handler. If
// the client passed an acknowledgement callback it gets rateLimited; the client is also warned once
// per window instead of once per dropped event.
const rateLimit = (socket, next) => {
    const hits = new Map();
    const warned = new Set();

    socket.use((packet, nextPacket) => {
        const [event] = packet;
        const limit = LIMITS[event];
        if (!limit) return nextPacket();

        const now = Date.now();
        const recent = (hits.get(event) || []).filter(at => now - at < limit.windowMs);
        if (recent.length >= limit.max) {
            const ack = packet.at(-1);
            if (typeof ack === 'function') ack({ok: false, reason: 'rateLimited'});
            if (!warned.has(event)) {
                warned.add(event);
                setTimeout(() => warned.delete(event), limit.windowMs).unref();
                emitSystemMessage(socket.nsp, socket, 'Too many requests, slow down');
            }
            return;
        }
        recent.push(now);
        hits.set(event, recent);
        nextPacket();
    });

    next();
};

module.exports = {rateLimit, LIMITS};
