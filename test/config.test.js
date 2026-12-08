const test = require('node:test');
const assert = require('node:assert/strict');
const {validateProductionSecrets, parseCorsOrigins, DEFAULT_JWT_TOKEN, DEFAULT_DB_PASSWORD} = require('../config/config');

const production = (overrides = {}) => ({
    NODE_ENV: 'production',
    JWT_TOKEN: 'a-real-secret',
    POSTGRES_PASSWORD: 'a-real-password',
    RABBITMQ_PASSWORD: 'a-real-password',
    ...overrides
});

test('development defaults are allowed outside production', () => {
    assert.doesNotThrow(() => validateProductionSecrets({
        NODE_ENV: 'development',
        JWT_TOKEN: DEFAULT_JWT_TOKEN,
        POSTGRES_PASSWORD: DEFAULT_DB_PASSWORD,
        RABBITMQ_PASSWORD: DEFAULT_DB_PASSWORD
    }));
});

test('production rejects the default JWT secret', () => {
    assert.throws(
        () => validateProductionSecrets(production({JWT_TOKEN: DEFAULT_JWT_TOKEN})),
        /JWT_TOKEN/
    );
});

test('production rejects missing or default service passwords', () => {
    assert.throws(() => validateProductionSecrets(production({POSTGRES_PASSWORD: undefined})), /POSTGRES_PASSWORD/);
    assert.throws(() => validateProductionSecrets(production({RABBITMQ_PASSWORD: DEFAULT_DB_PASSWORD})), /RABBITMQ_PASSWORD/);
});

test('production passes with explicit secrets', () => {
    assert.doesNotThrow(() => validateProductionSecrets(production()));
});

test('CORS origins are trimmed and empty entries dropped', () => {
    assert.deepEqual(parseCorsOrigins(' https://a.example , ,https://b.example '), ['https://a.example', 'https://b.example']);
});
