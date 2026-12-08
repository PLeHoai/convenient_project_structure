package com.convpack.eventbus.broker.console;

import com.convpack.eventbus.api.CvpEventBusSubject;
import com.convpack.eventbus.api.CvpHandlerConfigCustomizer;
import lombok.Builder;
import lombok.Getter;

import java.util.Objects;
import java.util.Optional;

/**
 * Lombok {@code @Builder}-powered Console handler configuration customizer implementing
 * {@link CvpHandlerConfigCustomizer}.
 */
@Getter
@Builder(toBuilder = true)
public final class ConsoleHandlerConfigCustomizer implements CvpHandlerConfigCustomizer<ConsoleHandlerConfig> {

    /** Logical event bus subject converted to a console channel by {@link ConsoleSubjectMapper}. */
    private final CvpEventBusSubject subject;

    /** Optional logical DLQ subject. */
    private final CvpEventBusSubject dlqSubject;

    /** Enables simulated explicit ack semantics. */
    @Builder.Default
    private final boolean durable = false;

    /** Concurrency level (defaults to 1). */
    @Builder.Default
    private final int concurrency = 1;

    /** Whether to log CloudEvent envelope metadata (never logs raw binary/sensitive data at INFO). */
    @Builder.Default
    private final boolean logPayloadMetadata = true;

    @Override
    public ConsoleHandlerConfig apply() {
        Objects.requireNonNull(subject, "ConsoleHandlerConfigCustomizer.subject must not be null");
        String channel = ConsoleSubjectMapper.toConsoleChannel(subject);
        if (concurrency < 1) {
            throw new IllegalArgumentException("concurrency must be >= 1");
        }
        return new ConsoleHandlerConfig(
                subject,
                channel,
                durable,
                concurrency,
                Optional.ofNullable(dlqSubject),
                logPayloadMetadata
        );
    }
}
