package com.convpack.eventbus.api;

/**
 * Shared definitions for {@code cvp-eventbus} handler and broker registrations.
 */
public final class CvpEventHandlerDefinition {

    private CvpEventHandlerDefinition() {
    }

    /**
     * Supported message broker backends for {@code cvp-eventbus} handlers.
     */
    public enum HandlerType {
        NATS,
        KAFKA,
        RABBITMQ,
        CONSOLE
    }
}
