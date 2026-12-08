const {emitSystemMessage} = require('./getLobbyData');

// Per-socket sliding windows for the events a client can repeat. Leftovers are
// overwritten per socket, so the state disappears together with the socket.
const LIMITS = {
    join: {max: 5, windowMs: 10_000},
    generateGame: {max: 3, windowMs: 10_000},
    openedBubble: {max: 15, windowMs: 5_000},
    chatMessage: {max: 5, windowMs: 5_000},
    userPause: {max: 2, windowMs: 5_000},
    leaveGame: {max: 3, windowMs: 10_000}
};

// socket.io packet middleware: over-limit events are dropped and the client is
// told once per window instead of once per dropped event.
const rateLimit = (socket, next) => {
    const hits = new Map();
    const warned = new Set();

    socket.use(([event], nextPacket) => {
        const limit = LIMITS[event];
        if (!limit) return nextPacket();

        const now = Date.now();
        const recent = (hits.get(event) || []).filter(at => now - at < limit.windowMs);
        if (recent.length >= limit.max) {
            if (!warned.has(event)) {
                warned.add(event);
                setTimeout(() => warned.delete(event), limit.windowMs).unref();
                emitSystemMessage(socket.nsp, socket, 'Too many requests, slow down');
            }
            return nextPacket();
        }
        recent.push(now);
        hits.set(event, recent);
        nextPacket();
    });

    next();
};

module.exports = {rateLimit, LIMITS};
