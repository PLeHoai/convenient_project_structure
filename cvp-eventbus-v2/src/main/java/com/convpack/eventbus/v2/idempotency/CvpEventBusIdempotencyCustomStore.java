package com.convpack.eventbus.v2.idempotency;

/**
 * Extension interface for application developers providing a custom idempotency store
 * (for example, backed by PostgreSQL, MongoDB, DynamoDB, or a custom cache).
 *
 * <p>When a Spring bean implementing {@code CvpEventBusIdempotencyCustomStore} is present in
 * the application context, {@code cvp-eventbus-v2} auto-configuration automatically selects it
 * with highest precedence over the built-in In-Memory, NATS Key-Value, and Redis stores.
 */
public interface CvpEventBusIdempotencyCustomStore extends CvpEventBusIdempotencyStore {
}
