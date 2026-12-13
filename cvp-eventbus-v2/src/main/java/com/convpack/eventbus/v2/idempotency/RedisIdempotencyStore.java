package com.convpack.eventbus.v2.idempotency;

import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Distributed {@link CvpEventBusIdempotencyStore} backed by Spring Data Redis ({@link StringRedisTemplate}).
 *
 * <p>All keys are isolated under {@code keyPrefix} (default {@code "cvp:eventbus:idem:"}),
 * and {@link #clear()} uses incremental cursor {@code SCAN} restricted strictly to that prefix
 * so unrelated Redis data is never touched.
 *
 * <p>Activated optionally via {@code @ConditionalOnClass(StringRedisTemplate.class)} so
 * services not using Redis never incur Redis transitive dependencies.
 */
public final class RedisIdempotencyStore implements CvpEventBusIdempotencyStore {

    public static final String DEFAULT_KEY_PREFIX = "cvp:eventbus:idem:";
    private static final int CLEAR_BATCH_SIZE = 200;

    private final StringRedisTemplate redisTemplate;
    private final String keyPrefix;
    private final Duration defaultTtl;

    public RedisIdempotencyStore(StringRedisTemplate redisTemplate) {
        this(redisTemplate, DEFAULT_KEY_PREFIX, Duration.ofHours(24));
    }

    public RedisIdempotencyStore(StringRedisTemplate redisTemplate, String keyPrefix, Duration defaultTtl) {
        this.redisTemplate = Objects.requireNonNull(redisTemplate, "redisTemplate must not be null");
        Objects.requireNonNull(keyPrefix, "keyPrefix must not be null");
        if (keyPrefix.isBlank()) {
            throw new IllegalArgumentException("keyPrefix must not be blank");
        }
        this.keyPrefix = keyPrefix;
        this.defaultTtl = Objects.requireNonNull(defaultTtl, "defaultTtl must not be null");
        if (defaultTtl.isZero() || defaultTtl.isNegative()) {
            throw new IllegalArgumentException("defaultTtl must be positive, got " + defaultTtl);
        }
    }

    @Override
    public Optional<String> get(String key) {
        validateKey(key);
        return Optional.ofNullable(redisTemplate.opsForValue().get(prefixed(key)));
    }

    @Override
    public void put(String key, String value) {
        put(key, value, defaultTtl);
    }

    @Override
    public void put(String key, String value, Duration ttl) {
        validateKey(key);
        Objects.requireNonNull(value, "value must not be null");
        Duration effectiveTtl = (ttl != null && !ttl.isZero() && !ttl.isNegative()) ? ttl : defaultTtl;
        redisTemplate.opsForValue().set(prefixed(key), value, effectiveTtl);
    }

    @Override
    public void remove(String key) {
        validateKey(key);
        redisTemplate.delete(prefixed(key));
    }

    @Override
    public void clear() {
        ScanOptions options = ScanOptions.scanOptions()
                .match(keyPrefix + "*")
                .count(CLEAR_BATCH_SIZE)
                .build();
        try (Cursor<String> cursor = redisTemplate.scan(options)) {
            List<String> batch = new ArrayList<>(CLEAR_BATCH_SIZE);
            while (cursor.hasNext()) {
                batch.add(cursor.next());
                if (batch.size() >= CLEAR_BATCH_SIZE) {
                    redisTemplate.delete(batch);
                    batch.clear();
                }
            }
            if (!batch.isEmpty()) {
                redisTemplate.delete(batch);
            }
        }
    }

    private String prefixed(String key) {
        return keyPrefix + key;
    }

    private static void validateKey(String key) {
        Objects.requireNonNull(key, "key must not be null");
        if (key.isBlank()) {
            throw new IllegalArgumentException("key must not be blank");
        }
    }
}
