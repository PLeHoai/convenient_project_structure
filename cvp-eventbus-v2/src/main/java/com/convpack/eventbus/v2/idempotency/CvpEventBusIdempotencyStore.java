package com.convpack.eventbus.v2.idempotency;

import java.time.Duration;
import java.util.Optional;

/**
 * Storage contract powering {@link com.convpack.eventbus.v2.api.CvpEventHandler#useIdempotencyStore()}.
 *
 * <p><strong>Two-Phase Idempotency Convention:</strong>
 * <ul>
 *   <li>{@link #STATUS_IN_PROGRESS} ({@code "0"}): Written before invoking the handler.
 *       If a subsequent delivery reads {@code "0"} or empty ({@code Optional.empty()}),
 *       the message is considered eligible for processing (safe retry after crashes or NAKs).</li>
 *   <li>{@link #STATUS_PROCESSED} ({@code "1"}): Written only for messages finalized as
 *       acknowledged by the handler's return value, immediately prior to sending broker ACK.
 *       If a subsequent delivery reads {@code "1"}, the message is skipped and immediately ACKed.</li>
 * </ul>
 *
 * <p>Implementations must be thread-safe. To plug in a custom backing store in Spring Boot,
 * register a bean implementing {@link CvpEventBusIdempotencyCustomStore}.
 */
public interface CvpEventBusIdempotencyStore {

    /** Entry value indicating a message has been claimed / is in progress (eligible to reprocess on retry). */
    String STATUS_IN_PROGRESS = "0";

    /** Entry value indicating a message has been successfully processed (duplicates are skipped and ACKed). */
    String STATUS_PROCESSED = "1";

    /**
     * Retrieves the stored status value for {@code key}, if present and unexpired.
     *
     * @param key non-blank idempotency key
     * @return optional stored value (typically {@code "0"} or {@code "1"})
     */
    Optional<String> get(String key);

    /**
     * Stores {@code value} for {@code key} using the store's default retention policy.
     *
     * @param key   non-blank idempotency key
     * @param value non-null status value (e.g. {@code "0"} or {@code "1"})
     */
    void put(String key, String value);

    /**
     * Stores {@code value} for {@code key} with an explicit expiration TTL.
     * Custom implementations that manage retention externally may inherit this default delegation.
     *
     * @param key   non-blank idempotency key
     * @param value non-null status value
     * @param ttl   positive expiration duration
     */
    default void put(String key, String value, Duration ttl) {
        put(key, value);
    }

    /**
     * Removes the entry associated with {@code key}, if present.
     *
     * @param key non-blank idempotency key
     */
    void remove(String key);

    /**
     * Removes all idempotency entries managed by this store (scoped to the store's bucket/prefix).
     */
    void clear();

    /**
     * Returns {@code true} strictly when {@code key} is already marked {@link #STATUS_PROCESSED} ({@code "1"}).
     * Missing entries and entries marked {@link #STATUS_IN_PROGRESS} ({@code "0"}) return {@code false}
     * so the message can be processed or retried cleanly.
     *
     * @param key scoped idempotency key
     * @return {@code true} if already completed and should be skipped
     */
    default boolean isAlreadyProcessed(String key) {
        return get(key).map(STATUS_PROCESSED::equals).orElse(false);
    }

    /**
     * Phase 1: Records {@link #STATUS_IN_PROGRESS} ({@code "0"}) before invoking business logic.
     *
     * @param key scoped idempotency key
     * @param ttl retention TTL
     */
    default void markInProgress(String key, Duration ttl) {
        put(key, STATUS_IN_PROGRESS, ttl);
    }

    /**
     * Phase 2: Records {@link #STATUS_PROCESSED} ({@code "1"}) after business logic succeeds and before broker ACK.
     *
     * @param key scoped idempotency key
     * @param ttl retention TTL
     */
    default void markProcessed(String key, Duration ttl) {
        put(key, STATUS_PROCESSED, ttl);
    }
}
