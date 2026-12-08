const test = require('node:test');
const assert = require('node:assert/strict');
const {rateLimit, LIMITS} = require('../utils/rateLimit');

const fakeSocket = () => {
    const emitted = [];
    const handlers = [];
    return {
        id: 'socket-1',
        emitted,
        nsp: {to: () => ({emit: (event, payload) => emitted.push({event, payload})})},
        use: handler => handlers.push(handler),
        handlers
    };
};

const setup = () => {
    const socket = fakeSocket();
    rateLimit(socket, () => {});
    const calls = {handled: 0, acks: []};
    const handle = (...packet) => socket.handlers[0](packet, () => calls.handled++);
    return {socket, handle, calls};
};

test('drops events over the limit, answers the ack and warns once per window', () => {
    const {socket, handle, calls} = setup();

    for (let i = 0; i < LIMITS.sendOpenedBubble.max; i++) handle('sendOpenedBubble', {bubbleId: i});
    assert.equal(calls.handled, LIMITS.sendOpenedBubble.max);

    handle('sendOpenedBubble', {bubbleId: 99}, result => calls.acks.push(result));
    handle('sendOpenedBubble', {bubbleId: 100}, result => calls.acks.push(result));

    assert.equal(calls.handled, LIMITS.sendOpenedBubble.max, 'over-limit events never reach the handler');
    assert.deepEqual(calls.acks, [
        {ok: false, reason: 'rateLimited'},
        {ok: false, reason: 'rateLimited'}
    ]);
    assert.equal(socket.emitted.length, 1);
    assert.equal(socket.emitted[0].event, 'systemMessage');
    assert.match(JSON.parse(socket.emitted[0].payload).message, /Too many requests/);
});

test('the limits of different events are independent', () => {
    const {socket, handle, calls} = setup();

    for (let i = 0; i < LIMITS.chatMessage.max; i++) handle('chatMessage', {message: 'hi'});
    assert.equal(calls.handled, LIMITS.chatMessage.max);

    handle('sendOpenedBubble', {bubbleId: 0});
    assert.equal(calls.handled, LIMITS.chatMessage.max + 1);
    assert.equal(socket.emitted.length, 0);
});

test('events without a limit always pass', () => {
    const {socket, handle, calls} = setup();

    for (let i = 0; i < 100; i++) handle('ping');
    assert.equal(calls.handled, 100);
    assert.equal(socket.emitted.length, 0);
});
