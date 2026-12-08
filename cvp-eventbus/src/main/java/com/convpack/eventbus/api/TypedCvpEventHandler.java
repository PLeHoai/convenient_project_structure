package com.convpack.eventbus.api;

import io.cloudevents.CloudEvent;

/**
 * Typed fire-and-forget (at-most-once) event handler.
 *
 * <p>The container automatically deserializes the CloudEvent data payload into {@code T}
 * (via JSON or {@code cvp-proto} Protobuf serializer) while still providing the enclosing
 * {@link CloudEvent} for headers and extension attributes.
 *
 * @param <T> domain payload type (POJO, Java record, or Protobuf {@code Message}/{@code MessageLite})
 */
public interface TypedCvpEventHandler<T> extends CvpEventBusHandler {

    /**
     * Returns the concrete Java class of the expected domain payload.
     *
     * @return payload class
     */
    Class<T> payloadType();

    /**
     * Handles a deserialized payload alongside its enclosing {@link CloudEvent}.
     *
     * @param event   CloudEvent v1.0 envelope
     * @param payload deserialized domain payload
     */
    void handle(CloudEvent event, T payload);
}
