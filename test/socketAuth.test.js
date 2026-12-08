const test = require('node:test');
const assert = require('node:assert/strict');
const {tokenFromCookieHeader} = require('../utils/socketAuth');

test('reads the token from a cookie header', () => {
    assert.equal(tokenFromCookieHeader('session=1; token=abc.def.ghi; other=x'), 'abc.def.ghi');
});

test('ignores other cookies and empty values', () => {
    assert.equal(tokenFromCookieHeader('session=1; other=x'), null);
    assert.equal(tokenFromCookieHeader('token=; session=1'), null);
    assert.equal(tokenFromCookieHeader(undefined), null);
});
