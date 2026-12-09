const {verify} = require('jsonwebtoken');
const {JWTToken} = require('../config/config');
const {getCachedUserProfile} = require('./userProfileCache');

// The gateway issues the JWT as an HttpOnly cookie, so page scripts cannot read it. Browsers send
// it on the handshake (`withCredentials`); non-browser clients and older pages can still pass it
// in handshake auth. Guests connect without a token; a bad or expired one is refused, so the
// client can tell the user to sign in again (connect_error "unauthorized").
//
// The token is verified once, here. Handlers identify the player by `socket.data.userId` and never
// re-check the token: a 15-minute access token must not cut a long game short.
async function socketAuth(socket, next, redisClient) {
    const token = socket.handshake.auth?.token || tokenFromCookieHeader(socket.handshake.headers?.cookie);
    if (!token) return next();

    let userId;
    try {
        const subject = verify(token, JWTToken).sub;
        if (!subject) throw new Error('no subject');
        userId = String(subject);
    } catch {
        return next(new Error('unauthorized'));
    }

    socket.data.userId = userId;
    if (redisClient) {
        try {
            socket.data.user = await getCachedUserProfile(redisClient, userId);
            // A ban closes new handshakes too; the client shows an auth error instead of looping
            // through refresh (only 'unauthorized' triggers a refresh).
            if (socket.data.user.locked) return next(new Error('banned'));
        } catch {
            return next(new Error('unauthorized'));
        }
    }
    next();
}

function tokenFromCookieHeader(header) {
    if (!header) return null;
    for (const pair of header.split(';')) {
        const separator = pair.indexOf('=');
        if (separator === -1) continue;
        if (pair.slice(0, separator).trim() !== 'token') continue;
        const value = pair.slice(separator + 1).trim();
        return value ? decodeURIComponent(value) : null;
    }
    return null;
}

// The profile behind the handshake, fetched lazily for tests and for sockets created before the
// middleware had Redis. Handlers must use this instead of verifying a token again. refresh=true
// re-reads the shared cache, so a ban (which evicts it) is seen on the next join even when the
// socket authenticated before it.
async function socketUser(redisClient, socket, {refresh = false} = {}) {
    if (!refresh && socket.data?.user) return socket.data.user;
    if (!socket.data?.userId) return null;
    socket.data.user = await getCachedUserProfile(redisClient, socket.data.userId);
    return socket.data.user;
}

// Answers a client's acknowledgement callback, if it passed one.
function reply(ack, result) {
    if (typeof ack === 'function') ack(result);
}

module.exports = {socketAuth, tokenFromCookieHeader, socketUser, reply};
