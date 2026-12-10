if not redis.call('HGET', KEYS[1], 'active') then
    return redis.error_reply('S3 epoch not initialized')
end
local statuses = {}
for offset = 1, #ARGV, 512 do
    local batch = redis.call('HMGET', KEYS[2], unpack(ARGV, offset, math.min(offset + 511, #ARGV)))
    for _, value in ipairs(batch) do statuses[#statuses + 1] = value end
end
return statuses
