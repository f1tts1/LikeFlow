-- One Redis primary owns sequence allocation and all state transitions.
local prefix = KEYS[1]
local meta = prefix .. 'meta'
local queue = prefix .. 'sealed'
local op = ARGV[1]
local seq = redis.call('HGET', meta, 'active')
if not seq then return redis.error_reply('S3 epoch not initialized') end
local data = prefix .. 'delta:' .. seq
local first = redis.call('HGET', meta, 'first')
local maxPairs = tonumber(ARGV[2])
local maxSealed = tonumber(ARGV[3])
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)

local function seal(size)
    redis.call('RPUSH', queue, seq .. ':' .. first .. ':' .. size)
    redis.call('HINCRBY', meta, 'active', 1)
    redis.call('HDEL', meta, 'first')
end

if op == 'read' then
    local statuses = {}
    local user = prefix .. 'user:' .. ARGV[4]
    for offset = 5, #ARGV, 512 do
        local fields = {}
        for i = offset, math.min(offset + 511, #ARGV) do fields[#fields + 1] = ARGV[i] end
        local batch = redis.call('HMGET', user, unpack(fields))
        for _, value in ipairs(batch) do statuses[#statuses + 1] = value end
    end
    return statuses
end

local head = redis.call('LINDEX', queue, 0)
if op == 'clean' then
    if head ~= ARGV[4] then return 0 end
    local number = string.match(head, '^(%d+):')
    local sealedData = prefix .. 'delta:' .. number
    -- Redis does not roll back commands executed before a Lua runtime error.
    if not (redis.acl_check_cmd('UNLINK', sealedData)
            and redis.acl_check_cmd('LPOP', queue)
            and redis.acl_check_cmd('HSET', meta, 'cleaned', number)) then
        return redis.error_reply('S3 cleanup commands denied')
    end
    redis.call('UNLINK', sealedData)
    redis.call('LPOP', queue)
    redis.call('HSET', meta, 'cleaned', number)
    return 1
end

local length = redis.call('LLEN', queue)
local size = redis.call('HLEN', data)
if op == 'seal' then
    if not first or length >= maxSealed then return 0 end
    if ARGV[4] == 'force' or now - tonumber(first) >= tonumber(ARGV[5]) then
        seal(size)
        return 1
    end
    return 0
end

local user = prefix .. 'user:' .. ARGV[4]
local blog = ARGV[5]
local change = tonumber(ARGV[6])
local state = redis.call('HGET', user, blog)
if state and state ~= '1' then return redis.error_reply('Invalid S3 state') end
if (change == 1 and state) or (change == -1 and not state) then return -1 end
local oldest = head and string.match(head, '^%d+:(%d+):') or first
if length >= maxSealed or (oldest and now - tonumber(oldest) >= tonumber(ARGV[7])) then
    return 0
end

local pair = ARGV[4] .. ':' .. blog
local previous = redis.call('HGET', data, pair)
if previous and previous ~= '1' and previous ~= '-1' then
    return redis.error_reply('Invalid S3 delta')
end
local net = (tonumber(previous) or 0) + change
if net < -1 or net > 1 or size >= maxPairs then
    return redis.error_reply('Invalid S3 active slice')
end
if not first then
    first = string.format('%.0f', now)
    redis.call('HSET', meta, 'first', first)
end
if change == 1 then redis.call('HSET', user, blog, '1')
else redis.call('HDEL', user, blog) end
if net == 0 then
    redis.call('HDEL', data, pair)
    size = size - 1
else
    redis.call('HSET', data, pair, tostring(net))
    if not previous then size = size + 1 end
end
if size == maxPairs then seal(size) end
return {seq, string.format('%.0f', now)}
