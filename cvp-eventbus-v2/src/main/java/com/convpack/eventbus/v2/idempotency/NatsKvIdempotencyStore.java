package com.convpack.eventbus.v2.idempotency;

import com.convpack.eventbus.v2.api.exception.CvpEventBusException;
import io.nats.client.Connection;
import io.nats.client.JetStreamApiException;
import io.nats.client.KeyValue;
import io.nats.client.KeyValueManagement;
import io.nats.client.api.KeyValueConfiguration;
import io.nats.client.api.KeyValueEntry;
import io.nats.client.api.KeyValueOperation;
import io.nats.client.api.StorageType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Distributed {@link CvpEventBusIdempotencyStore} backed by NATS JetStream Key-Value.
 *
 * <p>Lazily auto-provisions the configured KV bucket with bucket-level TTL ({@code ttl}) and
 * {@link StorageType}. Uses {@link ReentrantLock} (never {@code synchronized} around I/O)
 * to remain Virtual Thread friendly.
 */
public final class NatsKvIdempotencyStore implements CvpEventBusIdempotencyStore {

    private static final Logger log = LoggerFactory.getLogger(NatsKvIdempotencyStore.class);
    private static final int STREAM_NOT_FOUND_ERR_CODE = 10059;
    private static final int NO_MESSAGE_FOUND_ERR_CODE = 10037;

    private final Connection connection;
    private final String bucketName;
    private final Duration bucketTtl;
    private final StorageType storageType;
    private final ReentrantLock initLock = new ReentrantLock();

    private volatile KeyValue keyValue;

    public NatsKvIdempotencyStore(
            Connection connection,
            String bucketName,
            Duration bucketTtl,
            StorageType storageType
    ) {
        this.connection = Objects.requireNonNull(connection, "connection must not be null");
        Objects.requireNonNull(bucketName, "bucketName must not be null");
        if (bucketName.isBlank()) {
            throw new IllegalArgumentException("bucketName must not be blank");
        }
        this.bucketName = bucketName.trim();
        this.bucketTtl = Objects.requireNonNull(bucketTtl, "bucketTtl must not be null");
        if (bucketTtl.isZero() || bucketTtl.isNegative()) {
            throw new IllegalArgumentException("bucketTtl must be positive, got " + bucketTtl);
        }
        this.storageType = Objects.requireNonNull(storageType, "storageType must not be null");
    }

    @Override
    public Optional<String> get(String key) {
        validateKey(key);
        try {
            KeyValueEntry entry = resolveKeyValue().get(key);
            if (entry == null || entry.getOperation() != KeyValueOperation.PUT) {
                return Optional.empty();
            }
            return Optional.ofNullable(entry.getValueAsString());
        } catch (IOException | JetStreamApiException ex) {
            throw new CvpEventBusException(
                    "Failed to read idempotency key '" + key + "' from NATS KV bucket '" + bucketName + "'", ex);
        }
    }

    @Override
    public void put(String key, String value) {
        validateKey(key);
        Objects.requireNonNull(value, "value must not be null");
        try {
            resolveKeyValue().put(key, value);
        } catch (IOException | JetStreamApiException ex) {
            throw new CvpEventBusException(
                    "Failed to write idempotency key '" + key + "' to NATS KV bucket '" + bucketName + "'", ex);
        }
    }

    @Override
    public void put(String key, String value, Duration ttl) {
        // NATS KV enforces TTL at the bucket level (maxAge); delegate to standard put.
        put(key, value);
    }

    @Override
    public void remove(String key) {
        validateKey(key);
        try {
            resolveKeyValue().delete(key);
        } catch (IOException | JetStreamApiException ex) {
            throw new CvpEventBusException(
                    "Failed to delete idempotency key '" + key + "' from NATS KV bucket '" + bucketName + "'", ex);
        }
    }

    @Override
    public void clear() {
        try {
            KeyValue kv = resolveKeyValue();
            List<String> keys = kv.keys();
            for (String key : keys) {
                kv.purge(key);
            }
        } catch (JetStreamApiException ex) {
            if (ex.getApiErrorCode() == NO_MESSAGE_FOUND_ERR_CODE) {
                return;
            }
            throw new CvpEventBusException("Failed to clear NATS KV bucket '" + bucketName + "'", ex);
        } catch (IOException | InterruptedException ex) {
            if (ex instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw new CvpEventBusException("Failed to clear NATS KV bucket '" + bucketName + "'", ex);
        }
    }

    public String bucketName() {
        return bucketName;
    }

    private KeyValue resolveKeyValue() throws IOException, JetStreamApiException {
        KeyValue current = keyValue;
        if (current != null) {
            return current;
        }
        initLock.lock();
        try {
            if (keyValue != null) {
                return keyValue;
            }
            ensureBucketProvisioned();
            keyValue = connection.keyValue(bucketName);
            return keyValue;
        } finally {
            initLock.unlock();
        }
    }

    private void ensureBucketProvisioned() throws IOException, JetStreamApiException {
        KeyValueManagement kvm = connection.keyValueManagement();
        try {
            kvm.getStatus(bucketName);
        } catch (JetStreamApiException ex) {
            if (ex.getApiErrorCode() != STREAM_NOT_FOUND_ERR_CODE) {
                throw ex;
            }
            KeyValueConfiguration config = KeyValueConfiguration.builder()
                    .name(bucketName)
                    .description("cvp-eventbus-v2 idempotency store")
                    .ttl(bucketTtl)
                    .storageType(storageType)
                    .maxHistoryPerKey(1)
                    .build();
            kvm.create(config);
            log.info("Auto-provisioned NATS KV idempotency bucket '{}' (ttl={}, storage={})",
                    bucketName, bucketTtl, storageType);
        }
    }

    private static void validateKey(String key) {
        Objects.requireNonNull(key, "key must not be null");
        if (key.isBlank()) {
            throw new IllegalArgumentException("key must not be blank");
        }
    }
}
