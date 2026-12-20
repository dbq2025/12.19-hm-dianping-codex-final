package com.hmdp.utils;

import cn.hutool.json.JSONUtil;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.util.Arrays;
import java.util.Collections;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Supplier;

@Component
public class CacheClient {
    private final StringRedisTemplate redis;
    private static final DefaultRedisScript<Long> FILL = new DefaultRedisScript<>(
            "if redis.call('get',KEYS[2])~=ARGV[1] then return 0 end " +
            "redis.call('psetex',KEYS[1],ARGV[3],ARGV[2]); redis.call('del',KEYS[2]); return 1", Long.class);
    private static final DefaultRedisScript<Long> UNLOCK = new DefaultRedisScript<>(
            "if redis.call('get',KEYS[1])==ARGV[1] then return redis.call('del',KEYS[1]) end return 0", Long.class);
    private static final DefaultRedisScript<Long> INVALIDATE = new DefaultRedisScript<>(
            "return redis.call('del',KEYS[1],KEYS[2])", Long.class);

    public CacheClient(StringRedisTemplate redis) {
        this.redis = redis;
    }

    public static String lockKey(String key) {
        return "lock:rebuild:" + key;
    }

    public void invalidate(String key) {
        redis.execute(INVALIDATE, Arrays.asList(key, lockKey(key)));
    }

    public String load(String key, Supplier<String> source, long ttlMillis, long emptyTtlMillis) {
        String lock = lockKey(key);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        do {
            String value = redis.opsForValue().get(key);
            if (value != null) return value;
            String token = UUID.randomUUID().toString();
            if (Boolean.TRUE.equals(redis.opsForValue().setIfAbsent(lock, token, 10, TimeUnit.SECONDS))) {
                try {
                    value = redis.opsForValue().get(key);
                    if (value != null) return value;
                    value = source.get();
                    if (Long.valueOf(1).equals(redis.execute(FILL, Arrays.asList(key, lock), token, value,
                            Long.toString(value.isEmpty() || "[]".equals(value) ? emptyTtlMillis : ttlMillis)))) {
                        return value;
                    }
                } finally {
                    redis.execute(UNLOCK, Collections.singletonList(lock), token);
                }
            }
            try {
                Thread.sleep(25);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new org.springframework.web.server.ResponseStatusException(
                        org.springframework.http.HttpStatus.SERVICE_UNAVAILABLE, "缓存重建中，请重试", e);
            }
        } while (System.nanoTime() < deadline);
        throw new org.springframework.web.server.ResponseStatusException(
                org.springframework.http.HttpStatus.SERVICE_UNAVAILABLE, "缓存重建中，请重试");
    }

    public <R, ID> R queryWithMutex(String prefix, ID id, Class<R> type,
                                  Function<ID, R> source, Long ttl, TimeUnit unit) {
        String json = load(prefix + id, () -> {
            R value = source.apply(id);
            return value == null ? "" : JSONUtil.toJsonStr(value);
        }, unit.toMillis(ttl), TimeUnit.MINUTES.toMillis(RedisConstants.CACHE_NULL_TTL));
        return json.isEmpty() ? null : JSONUtil.toBean(json, type);
    }
}
