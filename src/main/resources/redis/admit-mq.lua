local meta, stream, target, user = unpack(KEYS)
local blog, userId, like, maxPending, maxAge, expected = unpack(ARGV)
if redis.call('HGET', meta, 'ready') ~= '1' or (not expected and redis.call('HEXISTS', meta, 'closed') == 1) then
    return 0
end
if redis.call('HEXISTS', meta, 'inFlight') == 1 then
    return -2
end
if redis.call('TYPE', stream).ok ~= 'stream' then
    return redis.error_reply('S4 outbox missing')
end
if redis.call('XLEN', stream) >= tonumber(maxPending) then
    return -3
end
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local oldest = redis.call('XRANGE', stream, '-', '+', 'COUNT', 1)[1]
if oldest and now - tonumber(oldest[2][2]) >= tonumber(maxAge) then
    return -4
end
local present = redis.call('HGET', user, blog)
local prior = redis.call('HGET', target, blog)
if (present and present ~= '1') or (prior and not string.match(prior, '^%d+:[01]$'))
        or ((prior and string.sub(prior, -1) == '1') and present ~= '1')
        or (present and (not prior or string.sub(prior, -1) ~= '1')) then
    return redis.error_reply('S4 target and personal state disagree')
end
if expected then
    if prior ~= expected then
        return -1
    end
elseif (present == '1') == (like == '1') then
    return -1
end
redis.call('HINCRBY', meta, 'sequence', 1)
local version = redis.call('HGET', meta, 'sequence')
local id = version .. '-0'
redis.call('HSET', meta, 'inFlight', id)
redis.call('XADD', stream, id, 'time', string.format('%.0f', now), 'user', userId, 'blog', blog, 'like', like)
redis.call('HSET', target, blog, version .. ':' .. like)
if like == '1' then
    redis.call('HSET', user, blog, '1')
else
    redis.call('HDEL', user, blog)
end
return id
