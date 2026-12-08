package com.convpack.eventbus.api;

import io.cloudevents.CloudEvent;

/**
 * Raw CloudEvents v1.0 fire-and-forget (at-most-once) event handler.
 *
 * <p>Use this interface when you need direct access to the complete {@link CloudEvent}
 * (including attributes, extensions, and raw data) without manual acknowledgment semantics.
 */
public interface CvpEventHandler extends CvpEventBusHandler {

    /**
     * Handles an incoming {@link CloudEvent}.
     *
     * @param event CloudEvent v1.0 message
     */
    void handle(CloudEvent event);
}
