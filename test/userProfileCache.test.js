const {test} = require('node:test');
const assert = require('node:assert/strict');
const {Pool} = require('pg');
const {getCachedUserProfile} = require('../utils/userProfileCache');
test('cache stores only safe profile fields under its own key with one-hour expiry', async () => {
    const saved = new Map();
    let calls = 0;
    Pool.prototype.query = async (sql, args) => {
        calls++;
        assert.equal(sql, 'SELECT id, username, mmr, is_account_non_locked, email_verified FROM users WHERE id = $1');
        return {rows: args[0] === 1 ? [{id: 1, username: 'user', mmr: 2000, is_account_non_locked: true,
            email_verified: true, password: 'must-not-be-cached'}] : []};
    };
    const redis = {
        get: async key => saved.get(key),
        set: async (key, value, options) => {
            assert.equal(key, 'gameserver:user:1');
            assert.deepEqual(options, {EX: 3600});
            saved.set(key, value);
        }
    };
    const profile = {id: 1, username: 'user', mmr: 2000, locked: false, emailVerified: true};
    assert.deepEqual(await getCachedUserProfile(redis, 1), profile);
    assert.deepEqual(await getCachedUserProfile(redis, 1), profile);
    assert.equal(calls, 1);
    assert.equal(saved.get('gameserver:user:1').includes('password'), false);
    await assert.rejects(getCachedUserProfile(redis, 2), /User not found/);
});
