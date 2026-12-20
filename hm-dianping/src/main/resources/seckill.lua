-- KEYS: activity, stock, buyers, records, pending, pause, legacy buyers, created, delivery, user index (order operations)
local activity, stock, buyers, records, pending, pause, legacy, created, delivery = unpack(KEYS)
local op, voucher, user, id = unpack(ARGV)
local function stop()
    if op ~= 'audit' then redis.call('set', pause, '1', 'NX') end
    return 'UNAVAILABLE'
end
local mine = KEYS[10]
if op == 'reserve' or op == 'complete' or op == 'release' then
    if not mine then return stop() end
    local kind = redis.call('type',mine).ok
    if kind ~= 'none' and kind ~= 'hash' then return stop() end
    local indexed = redis.call('hget',mine,id)
    if indexed and indexed ~= voucher then return stop() end
    if indexed and op == 'reserve' and redis.call('hget',buyers,user) ~= id then return stop() end
end
if op == 'close' then
    redis.call('set', pause, 'closed')
    return 'OK'
end
if op == 'check' or op == 'complete' or op == 'delivery' then
    local time = ARGV[5]
    if redis.call('hget',buyers,user) ~= id or redis.call('hget',records,id) ~= user..':'..voucher..':'..time
        or not redis.call('zscore',created,'_') or not redis.call('zscore',pending,'_') then return 'MISMATCH' end
    if redis.call('type',delivery).ok ~= 'hash' or not redis.call('hget',delivery,id) then return 'MISMATCH' end
    local done = redis.call('zscore',created,id)
    local waiting = redis.call('zscore',pending,id)
    if (done and waiting) or (done or waiting) ~= time then return 'MISMATCH' end
    if op == 'complete' and not done then
        redis.call('zadd',created,time,id)
        redis.call('zrem',pending,id)
        redis.call('hdel',mine,id)
        redis.call('hdel',delivery,id..':review',id..':next')
    elseif op == 'delivery' then
        local generation = redis.call('hget',delivery,id..':retries') or '0'
        if generation ~= (ARGV[7] or '0') then return 'STALE' end
        if ARGV[6] ~= 'SENT' then redis.call('hset',delivery,id..':error',ARGV[6]) end
        if redis.call('hget',delivery,id) ~= 'SENT' then redis.call('hset',delivery,id,ARGV[6]) end
    end
    return 'OK'
end
local recovery = op == 'return' or op == 'audit' or op == 'health' or op == 'release' or op == 'claim' or op == 'review' or op == 'dbfail'
if not recovery and redis.call('exists', pause) == 1 then return 'UNAVAILABLE' end
if redis.call('exists', legacy) == 1 then return stop() end
local count = redis.call('exists', activity, stock, buyers, records, pending, created, delivery)
if count == 0 then
    if recovery or op == 'open' then return stop() end
    if op ~= 'stage' then return 'UNAVAILABLE' end
    redis.call('hset', activity, 'state','STAGED','start',ARGV[3],'end',ARGV[4],'initial',ARGV[5])
    redis.call('set', stock, ARGV[5])
    redis.call('hset', buyers, '_', '1')
    redis.call('hset', records, '_', '1')
    redis.call('zadd', pending, 0, '_')
    redis.call('zadd', created, 0, '_')
    redis.call('hset', delivery, '_','1')
    return 'OK'
end
for i, expected in ipairs({'hash','string','hash','hash','zset'}) do
    if redis.call('type', KEYS[i]).ok ~= expected then return stop() end
end
if redis.call('type',created).ok ~= 'zset' or not redis.call('zscore',created,'_')
    or redis.call('type',delivery).ok ~= 'hash' or redis.call('hget',delivery,'_') ~= '1' then return stop() end
local state, first, last, initial = unpack(redis.call('hmget',activity,'state','start','end','initial'))
local remaining = redis.call('get',stock)
local size = redis.call('hlen', buyers)
local returned = 'seckill:returned:'..voucher
local kind = redis.call('type', returned).ok
if kind ~= 'none' and kind ~= 'set' then return stop() end
local restored = redis.call('scard',returned)
if not tonumber(first) or not tonumber(last) or not tonumber(initial)
    or not remaining:match('^%d+$') or tostring(tonumber(remaining)) ~= remaining
    or tonumber(initial) - tonumber(remaining) ~= size - 1 - restored or tonumber(remaining) > tonumber(initial)
    or redis.call('hlen', records) ~= size or redis.call('zcard', pending) + redis.call('zcard',created) ~= size + 1
    or redis.call('hget',buyers,'_') ~= '1' or redis.call('hget',records,'_') ~= '1'
    or not redis.call('zscore',pending,'_') then return stop() end
-- Cancellation retains the buyer and the created index. Never use release here.
if op == 'return' then
    local time = redis.call('zscore',created,id)
    if not time or redis.call('zscore',pending,id) or redis.call('hget',buyers,user) ~= id
        or redis.call('hget',records,id) ~= user..':'..voucher..':'..time
        or not redis.call('hget',delivery,id) then return stop() end
    if redis.call('sismember',returned,id) == 1 then return 'OK' end
    if tonumber(remaining) >= tonumber(initial) then return stop() end
    redis.call('sadd',returned,id)
    redis.call('incr',stock)
    return 'OK'
end
if recovery then
    local clock = redis.call('time')
    local now = clock[1]*1000 + math.floor(clock[2]/1000)
    if op == 'audit' or op == 'health' then return tostring(now) end
    local time = ARGV[5]
    if redis.call('hget',buyers,user) ~= id or redis.call('hget',records,id) ~= user..':'..voucher..':'..time
        or redis.call('zscore',pending,id) ~= time or redis.call('zscore',created,id)
        or not redis.call('hget',delivery,id) then return 'MISMATCH' end
    if op == 'release' then
        if redis.call('hexists',delivery,id..':released') == 1 or tonumber(remaining) >= tonumber(initial) then return stop() end
        redis.call('incr',stock)
        redis.call('hdel',buyers,user)
        redis.call('hdel',records,id)
        redis.call('zrem',pending,id)
        redis.call('hdel',mine,id)
        redis.call('hset',delivery,id..':released',user..':'..voucher..':'..time)
        redis.call('hdel',delivery,id..':review',id..':next')
        return 'RELEASED'
    end
    if op == 'review' then
        redis.call('hset',delivery,id..':review',ARGV[6],id..':error',ARGV[6])
        return 'REVIEW'
    end
    if op == 'dbfail' then
        local failures = redis.call('hincrby',delivery,id..':failures',1)
        redis.call('hset',delivery,id..':error','DB_UNAVAILABLE',id..':dbNext',now+tonumber(ARGV[6])*math.min(4,failures))
        if failures >= 3 then redis.call('hset',delivery,id..':review','DB_UNAVAILABLE') end
        return 'WAIT'
    end
    redis.call('hdel',delivery,id..':failures',id..':dbNext')
    if tonumber(redis.call('hget',delivery,id..':next') or '0') > now then return 'WAIT' end
    if ARGV[8] ~= 'repair' and redis.call('hexists',delivery,id..':review') == 1 then return 'REVIEW' end
    local retries = tonumber(redis.call('hget',delivery,id..':retries') or '0')
    if retries >= tonumber(ARGV[7]) and ARGV[8] ~= 'repair' then
        redis.call('hset',delivery,id..':review','LIMIT')
        redis.call('hsetnx',delivery,id..':error','NO_RESULT')
        return 'REVIEW'
    end
    redis.call('hset',delivery,id..':retries',retries+1,id..':next',now+tonumber(ARGV[6])*2^math.min(2,retries))
    return tostring(retries+1)
end
if op == 'stage' or op == 'open' then
    if first ~= ARGV[3] or last ~= ARGV[4] then return stop() end
    if state == 'OPEN' and op == 'open' then return 'OK' end
    if state ~= 'STAGED' or size ~= 1 or initial ~= ARGV[5] then return stop() end
    if op == 'open' then redis.call('hset',activity,'state','OPEN') end
    return 'OK'
end
if state ~= 'OPEN' then return 'UNAVAILABLE' end
local clock = redis.call('time')
local now = clock[1]*1000 + math.floor(clock[2]/1000)
if now < tonumber(first) then return 'EARLY' end
if now >= tonumber(last) then return 'ENDED' end
if not user:match('^[1-9]%d*$') or not id:match('^[1-9]%d*$') then return 'UNAVAILABLE' end
local old = redis.call('hget', buyers, user)
if old then
    local pendingTime = redis.call('zscore',pending,old)
    local createdTime = redis.call('zscore',created,old)
    if pendingTime and createdTime then return stop() end
    local score = pendingTime or createdTime
    if not score or redis.call('hget',records,old) ~= user..':'..voucher..':'..score then return stop() end
    return 'OLD:'..old
end
if remaining == '0' then return 'EMPTY' end
if redis.call('hexists',delivery,id..':released')==1 or redis.call('hexists',records,id)==1 or redis.call('zscore',pending,id) then return stop() end
redis.call('hset',mine,id,voucher)
redis.call('decr', stock)
redis.call('hset', buyers, user,id)
redis.call('hset', records,id,user..':'..voucher..':'..now)
redis.call('zadd', pending,now,id)
redis.call('hset',delivery,id,'PENDING',id..':attempts','1')
return 'NEW:'..now
