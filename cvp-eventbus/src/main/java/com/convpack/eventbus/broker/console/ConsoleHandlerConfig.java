package com.convpack.eventbus.broker.console;

import com.convpack.eventbus.api.CvpEventBusSubject;
import com.convpack.eventbus.api.CvpEventHandlerDefinition;
import com.convpack.eventbus.api.HandlerConfig;

import java.util.Objects;
import java.util.Optional;

/**
 * Immutable handler configuration for the local/development Console event bus adapter.
 *
 * @param subject             logical event bus subject
 * @param resolvedDestination normalized console channel name
 * @param durable             whether simulated explicit ack semantics are enabled
 * @param concurrency         number of concurrent in-JVM dispatch workers
 * @param dlqSubject          optional DLQ channel for non-retryable failures
 * @param logPayloadMetadata  whether to emit structured SLF4J debug metadata on delivery
 */
public record ConsoleHandlerConfig(
        CvpEventBusSubject subject,
        String resolvedDestination,
        boolean durable,
        int concurrency,
        Optional<CvpEventBusSubject> dlqSubject,
        boolean logPayloadMetadata
) implements HandlerConfig {

    public ConsoleHandlerConfig {
        Objects.requireNonNull(subject, "subject must not be null");
        Objects.requireNonNull(resolvedDestination, "resolvedDestination must not be null");
        Objects.requireNonNull(dlqSubject, "dlqSubject must not be null");
        if (concurrency < 1) {
            throw new IllegalArgumentException("concurrency must be >= 1");
        }
    }

    @Override
    public CvpEventHandlerDefinition.HandlerType handlerType() {
        return CvpEventHandlerDefinition.HandlerType.CONSOLE;
    }
}
