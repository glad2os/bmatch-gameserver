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
    return {socket, handle: packet => socket.handlers[0](packet, () => {})};
};

test('drops events over the limit and warns once per window', () => {
    const {socket, handle} = setup();

    for (let i = 0; i < LIMITS.openedBubble.max; i++) handle(['openedBubble']);
    assert.equal(socket.emitted.length, 0);

    handle(['openedBubble']);
    handle(['openedBubble']);
    assert.equal(socket.emitted.length, 1);
    assert.equal(socket.emitted[0].event, 'systemMessage');
    assert.match(JSON.parse(socket.emitted[0].payload).message, /Too many requests/);
});

test('the limits of different events are independent', () => {
    const {socket, handle} = setup();

    for (let i = 0; i < LIMITS.chatMessage.max; i++) handle(['chatMessage']);
    assert.equal(socket.emitted.length, 0);

    handle(['openedBubble']);
    assert.equal(socket.emitted.length, 0);
});

test('events without a limit always pass', () => {
    const {socket, handle} = setup();

    for (let i = 0; i < 100; i++) handle(['ping']);
    assert.equal(socket.emitted.length, 0);
});
