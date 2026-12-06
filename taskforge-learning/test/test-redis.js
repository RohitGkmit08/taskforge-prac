/**
 * Node.js  ---> ioredis (Redis client library) --> Redis server
 * 
 * ioredis -> 1. Converts your JavaScript method calls into Redis protocol commands and handles communication.
 * 2. Formats commands, handles TCP communication and parses responses
 * 
- Node.js provides the networking capabilities.
- ioredis implements the Redis communication protocol and client functionality.
- Redis executes the commands.
 */

const Redis = require("ioredis");

const redis = new Redis({
    host: "127.0.0.1",
    port: 6379
})

async function testRedis(){
    try{
        await redis.set("taskforge:test", "connected");
        /*What happens when you execute redis.set() 
        1. Your JavaScript invokes the set() method exposed by ioredis.
        2. ioredis converts the arguments into a Redis command.
        3. It sends that command over a TCP connection to Redis.
        (TCP establishes a formal connection and guarantees that every packet arrives intact and in the exact order it was sent)
        4. Redis executes the command.
        5. Redis sends a response.
        6. ioredis converts the response into a JavaScript value.
        7. Your Promise resolves.
        */
        const result = await redis.get("taskforge:test");

        console.log("resdis response is :", result)
    }catch(err){
        console.log("error is :", err.message)
    }finally{
        await redis.quit(1)
    }
}

testRedis();

/**Why Nodejs cannot directly communicate with Redis 

1. Node.js knows how to communicate over a network, 
but it doesn't inherently know how to speak Redis's language.

2. When you write redis.set(), set() is not a built-in Node.js function. It comes from the ioredis library.
Redis expects commands in its own communication format (RESP).

3. 
 */