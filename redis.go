package main

import "github.com/redis/go-redis/v9"

// One Redis operation orders all replicas' arrivals and returns the corresponding history.
var appendEvent = redis.NewScript(`
redis.call("LPUSH", KEYS[1], ARGV[1])
redis.call("LTRIM", KEYS[1], 0, ARGV[2])
redis.call("EXPIRE", KEYS[1], 3600)
redis.call("INCR", KEYS[3])
redis.call("EXPIRE", KEYS[3], 3600)
redis.call("DEL", KEYS[2])
return redis.call("LRANGE", KEYS[1], 0, -1)`)

var snapshot = redis.NewScript(`
if ARGV[1] ~= "off" then
    local cached = redis.call("GET", KEYS[2])
    if cached then return {"hit", cached} end
end
local rows = redis.call("LRANGE", KEYS[1], 0, -1)
table.insert(rows, 1, redis.call("GET", KEYS[3]) or "0")
return rows`)

// A GET running concurrently with a POST must not repopulate an obsolete result.
var saveCache = redis.NewScript(`
if redis.call("GET", KEYS[3]) == ARGV[1] then
    return redis.call("SET", KEYS[2], ARGV[2], "EX", 60)
end
return 0`)
