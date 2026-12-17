if redis.call('HGET', KEYS[1], 'ready') ~= '1' then
    return nil
end
if redis.call('HEXISTS', KEYS[1], 'inFlight') == 1 then
    return -2
end
local statuses = {}
for offset = 1, #ARGV, 512 do
    local batch = redis.call('HMGET', KEYS[2], unpack(ARGV, offset, math.min(offset + 511, #ARGV)))
    for _, value in ipairs(batch) do statuses[#statuses + 1] = value end
end
return statuses
