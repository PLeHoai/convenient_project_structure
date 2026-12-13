package com.convpack.eventbus.v2.idempotency;

import com.convpack.eventbus.v2.autoconfigure.CvpEventBusV2AutoConfiguration;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class IdempotencyStoreTest {

    @Test
    void twoPhaseStatusSemanticsAllowNullAndZeroAndBlockOne() {
        InMemoryIdempotencyStore store = new InMemoryIdempotencyStore(Duration.ofMinutes(10));
        String key = IdempotencyKeyBuilder.buildKey("OrderHandler", "evt:123/456");

        assertThat(key).doesNotContain(":").doesNotContain("/");
        assertThat(store.get(key)).isEmpty();
        assertThat(store.isAlreadyProcessed(key)).isFalse();

        // Phase 1: mark "0" (in-progress) -> still eligible if retried after crash/nak
        store.markInProgress(key, Duration.ofMinutes(10));
        assertThat(store.get(key)).contains(CvpEventBusIdempotencyStore.STATUS_IN_PROGRESS);
        assertThat(store.isAlreadyProcessed(key)).isFalse();

        // Phase 2: mark "1" (processed) -> duplicate skipped
        store.markProcessed(key, Duration.ofMinutes(10));
        assertThat(store.get(key)).contains(CvpEventBusIdempotencyStore.STATUS_PROCESSED);
        assertThat(store.isAlreadyProcessed(key)).isTrue();

        store.remove(key);
        assertThat(store.get(key)).isEmpty();

        store.put("k1", "1");
        store.put("k2", "0");
        store.clear();
        assertThat(store.size()).isZero();
    }

    @Test
    void inMemoryStoreExpiresEntriesAfterTtl() {
        AtomicReference<Instant> now = new AtomicReference<>(Instant.parse("2026-01-01T00:00:00Z"));
        Clock mutableClock = new Clock() {
            @Override
            public ZoneId getZone() {
                return ZoneId.of("UTC");
            }

            @Override
            public Clock withZone(ZoneId zone) {
                return this;
            }

            @Override
            public Instant instant() {
                return now.get();
            }
        };

        InMemoryIdempotencyStore store = new InMemoryIdempotencyStore(Duration.ofSeconds(30), mutableClock);
        store.markProcessed("k-ttl", Duration.ofSeconds(10));
        assertThat(store.isAlreadyProcessed("k-ttl")).isTrue();

        now.set(now.get().plusSeconds(11));
        assertThat(store.get("k-ttl")).isEmpty();
        assertThat(store.isAlreadyProcessed("k-ttl")).isFalse();
    }

    @Test
    @SuppressWarnings("unchecked")
    void redisIdempotencyStoreDelegatesGetPutRemoveAndPrefixClear() {
        StringRedisTemplate template = mock(StringRedisTemplate.class);
        ValueOperations<String, String> valueOps = mock(ValueOperations.class);
        when(template.opsForValue()).thenReturn(valueOps);
        when(valueOps.get("cvp:idem:evt1")).thenReturn("1");

        Cursor<String> cursor = mock(Cursor.class);
        when(cursor.hasNext()).thenReturn(true, true, false);
        when(cursor.next()).thenReturn("cvp:idem:evt1", "cvp:idem:evt2");
        when(template.scan(any(ScanOptions.class))).thenReturn(cursor);

        RedisIdempotencyStore store = new RedisIdempotencyStore(template, "cvp:idem:", Duration.ofMinutes(5));
        assertThat(store.get("evt1")).contains("1");

        store.put("evt2", "0", Duration.ofMinutes(2));
        verify(valueOps).set("cvp:idem:evt2", "0", Duration.ofMinutes(2));

        store.remove("evt2");
        verify(template).delete("cvp:idem:evt2");

        store.clear();
        verify(template).delete(List.of("cvp:idem:evt1", "cvp:idem:evt2"));
    }

    @Test
    void autoConfigurationSelectsInMemoryByDefaultAndPrioritizesCustomStore() {
        ApplicationContextRunner runner = new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(CvpEventBusV2AutoConfiguration.class))
                .withPropertyValues("cvp.eventbus.nats.enabled=false");

        runner.run(ctx -> {
            assertThat(ctx).hasSingleBean(CvpEventBusIdempotencyStore.class);
            assertThat(ctx.getBean(CvpEventBusIdempotencyStore.class))
                    .isInstanceOf(InMemoryIdempotencyStore.class);
        });

        runner.withUserConfiguration(CustomStoreConfig.class).run(ctx -> {
            assertThat(ctx).hasSingleBean(CvpEventBusIdempotencyCustomStore.class);
            assertThat(ctx.getBean(CvpEventBusIdempotencyStore.class))
                    .isInstanceOf(TestCustomIdempotencyStore.class);
        });
    }

    @Configuration
    static class CustomStoreConfig {
        @Bean
        CvpEventBusIdempotencyCustomStore customStore() {
            return new TestCustomIdempotencyStore();
        }
    }

    static final class TestCustomIdempotencyStore implements CvpEventBusIdempotencyCustomStore {
        private final Map<String, String> backing = new ConcurrentHashMap<>();

        @Override
        public Optional<String> get(String key) {
            return Optional.ofNullable(backing.get(key));
        }

        @Override
        public void put(String key, String value) {
            backing.put(key, value);
        }

        @Override
        public void remove(String key) {
            backing.remove(key);
        }

        @Override
        public void clear() {
            backing.clear();
        }
    }
}
