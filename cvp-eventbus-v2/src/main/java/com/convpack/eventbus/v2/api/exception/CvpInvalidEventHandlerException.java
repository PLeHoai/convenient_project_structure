package com.convpack.eventbus.v2.api.exception;

/**
 * Thrown during startup validation when a {@link com.convpack.eventbus.v2.api.CvpEventHandler}
 * violates its configuration or method-override contract (for example, declaring
 * {@code useCloudEvent() == true} without overriding {@code handle(List<CloudEvent>)},
 * or {@code useCloudEvent() == false} without overriding {@code handleRaw(List<RawEvent>)}).
 */
public class CvpInvalidEventHandlerException extends CvpEventBusException {

    public CvpInvalidEventHandlerException(String message) {
        super(message);
    }

    public CvpInvalidEventHandlerException(String message, Throwable cause) {
        super(message, cause);
    }
}
