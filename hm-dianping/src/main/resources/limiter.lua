-- ARGV: unique member, fixed millis (empty in production), window/limit pairs.
-- All keys are checked before any quota is consumed.
redis.replicate_commands()
local member = ARGV[1]
local now = tonumber(ARGV[2])
if ARGV[2] == '' then
    local time = redis.call('TIME')
    now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
end
if not now or now < 0 or now % 1 ~= 0 or member == '' or #ARGV ~= 2 + 2 * #KEYS or #KEYS == 0 then
    return redis.error_reply('Invalid limiter parameters')
end
local rejected = 0
local retry = 0
local seen = {}
for i, key in ipairs(KEYS) do
    if seen[key] then return redis.error_reply("Duplicate quota key") end
    seen[key] = true
    local window = tonumber(ARGV[2*i+1])
    local limit = tonumber(ARGV[2*i+2])
    if not window or not limit or window < 1 or limit < 1 or window % 1 ~= 0 or limit % 1 ~= 0 then
        return redis.error_reply('Invalid quota')
    end
    if redis.call('ZSCORE', key, member) then
        return redis.error_reply('Duplicate limiter member')
    end
    redis.call('ZREMRANGEBYSCORE', key, '-inf', now - window)
    local count = redis.call('ZCARD', key)
    if count >= limit then
        local oldest = redis.call('ZRANGE', key, count-limit, count-limit, 'WITHSCORES')
        local wait = math.max(1, tonumber(oldest[2]) + window - now)
        if wait > retry then
            retry = wait
            rejected = i
        end
    end
end
if rejected ~= 0 then return {rejected, retry} end
for i, key in ipairs(KEYS) do
    if redis.call('ZADD', key, 'NX', now, member) ~= 1 then
        return redis.error_reply('Limiter insert failed')
    end
    redis.call('PEXPIRE', key, tonumber(ARGV[2*i+1]))
end
return {0, 0}
