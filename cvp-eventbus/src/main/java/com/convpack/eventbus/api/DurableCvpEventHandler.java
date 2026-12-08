package com.convpack.eventbus.api;

import io.cloudevents.CloudEvent;

/**
 * Raw CloudEvents v1.0 durable (at-least-once) event handler with explicit {@link AckContext}.
 *
 * <p>If {@link #handle(CloudEvent, AckContext)} returns normally without explicitly invoking
 * {@link AckContext#ack()}, {@link AckContext#nack()}, or {@link AckContext#term()}, the
 * container automatically acknowledges the message. Throwing
 * {@link com.convpack.eventbus.api.exception.RetryableEventException} triggers {@code nack},
 * while throwing {@link com.convpack.eventbus.api.exception.NonRetryableEventException}
 * routes the event to the configured DLQ and calls {@code term}.
 */
public interface DurableCvpEventHandler extends CvpEventBusHandler {

    @Override
    default boolean isDurable() {
        return true;
    }

    /**
     * Handles an incoming durable {@link CloudEvent} with explicit acknowledgment control.
     *
     * @param event CloudEvent v1.0 message
     * @param ack   explicit broker acknowledgment handle
     */
    void handle(CloudEvent event, AckContext ack);
}
