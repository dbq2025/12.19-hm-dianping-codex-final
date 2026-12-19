-- KEYS: activity, stock, buyers, records, pending, pause, legacy buyers, created, delivery
local activity, stock, buyers, records, pending, pause, legacy, created, delivery = unpack(KEYS)
local op, voucher, user, id = unpack(ARGV)
local function stop()
    redis.call('set', pause, '1')
    return 'UNAVAILABLE'
end
if op == 'close' then
    redis.call('set', pause, 'closed')
    return 'OK'
end
if op == 'check' or op == 'complete' or op == 'delivery' then
    local time = ARGV[5]
    if redis.call('hget',buyers,user) ~= id or redis.call('hget',records,id) ~= user..':'..voucher..':'..time
        or not redis.call('zscore',created,'_') or not redis.call('zscore',pending,'_') then return 'MISMATCH' end
    local done = redis.call('zscore',created,id)
    local waiting = redis.call('zscore',pending,id)
    if (done and waiting) or (done or waiting) ~= time then return 'MISMATCH' end
    if op == 'complete' and not done then
        redis.call('zadd',created,time,id)
        redis.call('zrem',pending,id)
    elseif op == 'delivery' and redis.call('hget',delivery,id) ~= 'SENT' then
        redis.call('hset',delivery,id,ARGV[6])
    end
    return 'OK'
end
if redis.call('exists', pause) == 1 then return 'UNAVAILABLE' end
if redis.call('exists', legacy) == 1 then return stop() end
local count = redis.call('exists', activity, stock, buyers, records, pending, created, delivery)
if count == 0 then
    if op == 'open' then return stop() end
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
if not tonumber(first) or not tonumber(last) or not tonumber(initial)
    or not remaining:match('^%d+$') or tostring(tonumber(remaining)) ~= remaining
    or tonumber(initial) - tonumber(remaining) ~= size - 1
    or redis.call('hlen', records) ~= size or redis.call('zcard', pending) + redis.call('zcard',created) ~= size + 1
    or redis.call('hget',buyers,'_') ~= '1' or redis.call('hget',records,'_') ~= '1'
    or not redis.call('zscore',pending,'_') then return stop() end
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
if redis.call('hexists',records,id)==1 or redis.call('zscore',pending,id) then return stop() end
redis.call('decr', stock)
redis.call('hset', buyers, user,id)
redis.call('hset', records,id,user..':'..voucher..':'..now)
redis.call('zadd', pending,now,id)
redis.call('hset',delivery,id,'PENDING',id..':attempts','1')
return 'NEW:'..now
