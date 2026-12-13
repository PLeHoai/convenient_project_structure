package com.convpack.eventbus.v2.idempotency;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Default thread-safe in-memory {@link CvpEventBusIdempotencyStore} backed by
 * {@link ConcurrentHashMap} with TTL expiration.
 *
 * <p>Automatically wired as the fallback store when a handler enables
 * {@code useIdempotencyStore() == true} and no {@link CvpEventBusIdempotencyCustomStore}
 * or external backend ({@code NATS_KV} / {@code REDIS}) is configured.
 */
public final class InMemoryIdempotencyStore implements CvpEventBusIdempotencyStore {

    private static final int CLEANUP_THRESHOLD = 1_024;

    private final ConcurrentMap<String, Entry> store = new ConcurrentHashMap<>();
    private final Duration defaultTtl;
    private final Clock clock;

    public InMemoryIdempotencyStore() {
        this(Duration.ofHours(24), Clock.systemUTC());
    }

    public InMemoryIdempotencyStore(Duration defaultTtl) {
        this(defaultTtl, Clock.systemUTC());
    }

    public InMemoryIdempotencyStore(Duration defaultTtl, Clock clock) {
        Objects.requireNonNull(defaultTtl, "defaultTtl must not be null");
        if (defaultTtl.isZero() || defaultTtl.isNegative()) {
            throw new IllegalArgumentException("defaultTtl must be positive, got " + defaultTtl);
        }
        this.defaultTtl = defaultTtl;
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    @Override
    public Optional<String> get(String key) {
        validateKey(key);
        Entry entry = store.get(key);
        if (entry == null) {
            return Optional.empty();
        }
        if (entry.isExpired(clock.instant())) {
            store.remove(key, entry);
            return Optional.empty();
        }
        return Optional.of(entry.value());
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

        Instant now = clock.instant();
        if (store.size() >= CLEANUP_THRESHOLD) {
            evictExpired(now);
        }
        store.put(key, new Entry(value, now.plus(effectiveTtl)));
    }

    @Override
    public void remove(String key) {
        validateKey(key);
        store.remove(key);
    }

    @Override
    public void clear() {
        store.clear();
    }

    /**
     * Returns the current approximate number of live (unexpired) entries in memory.
     */
    public int size() {
        evictExpired(clock.instant());
        return store.size();
    }

    private void evictExpired(Instant now) {
        store.entrySet().removeIf(e -> e.getValue().isExpired(now));
    }

    private static void validateKey(String key) {
        Objects.requireNonNull(key, "key must not be null");
        if (key.isBlank()) {
            throw new IllegalArgumentException("key must not be blank");
        }
    }

    private record Entry(String value, Instant expiresAt) {
        boolean isExpired(Instant now) {
            return !now.isBefore(expiresAt);
        }
    }
}
