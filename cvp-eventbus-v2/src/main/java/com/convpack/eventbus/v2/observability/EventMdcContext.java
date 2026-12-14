package com.convpack.eventbus.v2.observability;

import com.convpack.eventbus.v2.api.CvpCloudEventFactory;
import io.cloudevents.CloudEvent;
import org.slf4j.MDC;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Propagates CloudEvents v1.0 observability context ({@code ce_id}, {@code ce_type},
 * {@code ce_source}, {@code correlationid}, and W3C {@code traceparent}) into SLF4J {@link MDC}
 * with guaranteed restoration on close. Safe for Java 21 Virtual Threads.
 */
public final class EventMdcContext {

    public static final String MDC_CE_ID = "ce_id";
    public static final String MDC_CE_TYPE = "ce_type";
    public static final String MDC_CE_SOURCE = "ce_source";
    public static final String MDC_CORRELATION_ID = CvpCloudEventFactory.EXT_CORRELATION_ID;
    public static final String MDC_TRACEPARENT = CvpCloudEventFactory.EXT_TRACEPARENT;

    private static final List<String> MANAGED_KEYS = List.of(
            MDC_CE_ID,
            MDC_CE_TYPE,
            MDC_CE_SOURCE,
            MDC_CORRELATION_ID,
            MDC_TRACEPARENT
    );

    private EventMdcContext() {
    }

    public static Scope open(CloudEvent event) {
        Objects.requireNonNull(event, "event must not be null");
        Map<String, String> previous = capturePrevious();

        putIfPresent(MDC_CE_ID, event.getId());
        putIfPresent(MDC_CE_TYPE, event.getType());
        putIfPresent(MDC_CE_SOURCE, event.getSource() != null ? event.getSource().toString() : null);

        Object correlationId = event.getExtension(CvpCloudEventFactory.EXT_CORRELATION_ID);
        putIfPresent(MDC_CORRELATION_ID, correlationId != null ? correlationId.toString() : null);

        Object traceparent = event.getExtension(CvpCloudEventFactory.EXT_TRACEPARENT);
        putIfPresent(MDC_TRACEPARENT, traceparent != null ? traceparent.toString() : null);

        return new Scope(previous);
    }

    public static Scope openForBatch(String handlerName, String subject, int batchSize) {
        Map<String, String> previous = capturePrevious();
        putIfPresent(MDC_CE_SOURCE, handlerName);
        putIfPresent(MDC_CE_TYPE, subject + "[batch=" + batchSize + "]");
        return new Scope(previous);
    }

    private static Map<String, String> capturePrevious() {
        Map<String, String> previous = new HashMap<>(MANAGED_KEYS.size());
        for (String key : MANAGED_KEYS) {
            previous.put(key, MDC.get(key));
        }
        return previous;
    }

    private static void putIfPresent(String key, String value) {
        if (value != null && !value.isBlank()) {
            MDC.put(key, value);
        } else {
            MDC.remove(key);
        }
    }

    public static final class Scope implements AutoCloseable {

        private final Map<String, String> previousValues;

        private Scope(Map<String, String> previousValues) {
            this.previousValues = previousValues;
        }

        @Override
        public void close() {
            for (Map.Entry<String, String> entry : previousValues.entrySet()) {
                if (entry.getValue() == null) {
                    MDC.remove(entry.getKey());
                } else {
                    MDC.put(entry.getKey(), entry.getValue());
                }
            }
        }
    }
}
