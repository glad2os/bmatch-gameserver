const {verify} = require('jsonwebtoken');
const {JWTToken} = require('../config/config');

// Socket.IO middleware: the client sends its JWT once, in the handshake (`io(url, {auth: {token}})`),
// instead of in every message. Guests connect without a token; a bad or expired token is refused, so
// the client can tell the user to sign in again (connect_error "unauthorized").
function socketAuth(socket, next) {
    const token = socket.handshake.auth?.token;
    if (!token) return next();
    try {
        verify(token, JWTToken);
    } catch {
        return next(new Error('unauthorized'));
    }
    socket.data.token = token;
    next();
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

module.exports = {socketAuth, tokenOf, reply};
