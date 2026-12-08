package com.convpack.eventbus.api;

import io.cloudevents.CloudEvent;

/**
 * Typed durable (at-least-once) event handler with automatic payload deserialization
 * and explicit {@link AckContext} control.
 *
 * <p>Deserialization failures are wrapped in
 * {@link com.convpack.eventbus.api.exception.EventSerializationException} (a subtype of
 * {@link com.convpack.eventbus.api.exception.NonRetryableEventException}) so poison pills are
 * terminated and routed to the configured DLQ instead of looping indefinitely.
 *
 * @param <T> domain payload type (POJO, Java record, or Protobuf {@code Message}/{@code MessageLite})
 */
public interface DurableTypedCvpEventHandler<T> extends CvpEventBusHandler {

    @Override
    default boolean isDurable() {
        return true;
    }

    /**
     * Returns the concrete Java class of the expected domain payload.
     *
     * @return payload class
     */
    Class<T> payloadType();

    /**
     * Handles a deserialized payload alongside its enclosing {@link CloudEvent} and {@link AckContext}.
     *
     * @param event   CloudEvent v1.0 envelope
     * @param payload deserialized domain payload
     * @param ack     explicit broker acknowledgment handle
     */
    void handle(CloudEvent event, T payload, AckContext ack);
}
