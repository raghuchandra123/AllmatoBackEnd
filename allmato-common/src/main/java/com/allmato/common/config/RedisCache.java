package com.allmato.common.config;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.StringRedisConnection;
import org.springframework.data.redis.core.RedisTemplate;

@Configuration
public class RedisCache {

    @Autowired
    private RedisTemplate<String, Object> redisTemplate;

    public void setKeyObjectValue(String key, Object value) {
        redisTemplate.opsForValue().set(key, value);
    }

    public boolean containsKey(String key) {
        return redisTemplate.hasKey(key);
    }

    public Object getObjectValue(String key) {
        return redisTemplate.opsForValue().get(key);
    }

}
