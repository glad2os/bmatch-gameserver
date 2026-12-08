const {verify} = require('jsonwebtoken');
const {JWTToken} = require('../config/config');

// The gateway issues the JWT as an HttpOnly cookie, so page scripts cannot read it. Browsers send
// it on the handshake (`withCredentials`); non-browser clients and older pages can still pass it
// in handshake auth. Guests connect without a token; a bad or expired one is refused, so the
// client can tell the user to sign in again (connect_error "unauthorized").
function socketAuth(socket, next) {
    const token = socket.handshake.auth?.token || tokenFromCookieHeader(socket.handshake.headers?.cookie);
    if (!token) return next();
    try {
        verify(token, JWTToken);
    } catch {
        return next(new Error('unauthorized'));
    }
    socket.data.token = token;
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

// The token of the user behind a socket. Clients from before handshake auth still send it in each
// message; the handshake token wins so a message cannot act for another user than the connection.
function tokenOf(socket, data) {
    return socket.data?.token ?? data?.token;
}

// Answers a client's acknowledgement callback, if it passed one.
function reply(ack, result) {
    if (typeof ack === 'function') ack(result);
}

module.exports = {socketAuth, tokenFromCookieHeader, tokenOf, reply};
