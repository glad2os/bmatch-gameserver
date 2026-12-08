const test = require('node:test');
const assert = require('node:assert/strict');
const {registry, observeTurn, recordError, trackConnections} = require('../utils/metrics');

test('exposes the game and socket metrics', async () => {
    const io = {on: (name, handler) => {
        if (name === 'connection') handler({on: () => {}});
    }};
    trackConnections(io, 'test');
    observeTurn(12.5);
    recordError('test');

    const text = await registry.metrics();
    assert.match(text, /bmatch_connections\{server="test"\} 1/);
    assert.match(text, /bmatch_turn_seconds_count/);
    assert.match(text, /bmatch_errors_total\{source="test"\} 1/);
    assert.match(text, /bmatch_active_games 0/);
});
