const test = require('node:test');
const assert = require('node:assert/strict');

// A missing or wrong relative path in a server module only fails when the process starts, which
// the socket handler tests never do. Requiring the module graph catches it in CI.
test('server modules load without starting the services', () => {
    const lobby = require('../servers/lobbyServer');
    const game = require('../servers/gameServer');
    const matchmaking = require('../sockets/matchmaking');

    assert.equal(typeof lobby.startLobbyServer, 'function');
    assert.equal(typeof game.startGameServer, 'function');
    assert.equal(typeof matchmaking.startMatchmaking, 'function');
});
