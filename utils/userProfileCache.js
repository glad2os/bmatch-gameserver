const {postgresConfig} = require("../config/config");
const {fetchUserById} = require("./getPostgresqlUserData");

async function getCachedUserProfile(redisClient, userId) {
    const key = `gameserver:user:${userId}`;
    const cached = await redisClient.get(key);
    if (cached) return JSON.parse(cached);
    const user = await fetchUserById(userId, postgresConfig);
    if (!user) throw new Error("User not found");
    // The lock and verification flags are cached with the profile: a ban or a confirmation evicts
    // this key, so the next handshake or join sees the new state.
    const profile = {
        id: user.id, username: user.username, mmr: user.mmr,
        locked: user.is_account_non_locked === false,
        emailVerified: user.email_verified !== false
    };
    await redisClient.set(key, JSON.stringify(profile), {EX: 3600});
    return profile;
}

module.exports = {getCachedUserProfile};
