package com.convpack.eventbus.v2.api.exception;

/**
 * Thrown during startup validation when a {@link com.convpack.eventbus.v2.api.CvpEventHandler}
 * violates its configuration or method-override contract (for example, declaring
 * {@code useCloudEvent() == true} without overriding {@code handle(List<CloudEvent>)},
 * or {@code useCloudEvent() == false} without overriding {@code handleRaw(List<RawEvent>)}).
 */
public class InvalidEventHandlerException extends EventBusException {

    public InvalidEventHandlerException(String message) {
        super(message);
    }

    public InvalidEventHandlerException(String message, Throwable cause) {
        super(message, cause);
    }
}
