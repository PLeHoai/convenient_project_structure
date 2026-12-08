package com.convpack.eventbus.dispatch;

import com.convpack.eventbus.api.AckContext;
import com.convpack.eventbus.api.CvpEventBusHandler;
import com.convpack.eventbus.api.CvpEventHandler;
import com.convpack.eventbus.api.DurableCvpEventHandler;
import com.convpack.eventbus.api.DurableTypedCvpEventHandler;
import com.convpack.eventbus.api.EventSerializer;
import com.convpack.eventbus.api.TypedCvpEventHandler;
import com.convpack.eventbus.api.exception.EventBusException;
import com.convpack.eventbus.observability.EventMdcContext;
import io.cloudevents.CloudEvent;

import java.util.Objects;

/**
 * Broker-agnostic dispatcher that binds SLF4J MDC observability context, deserializes
 * typed payloads when required, and invokes the concrete {@link CvpEventBusHandler} subtype.
 */
public final class EventHandlerDispatcher {

    private final EventSerializer serializer;

    public EventHandlerDispatcher(EventSerializer serializer) {
        this.serializer = Objects.requireNonNull(serializer, "serializer must not be null");
    }

    /**
     * Dispatches a fire-and-forget {@link CloudEvent} to a non-durable handler.
     *
     * @param handler target event handler
     * @param event   incoming CloudEvent
     */
    public void dispatchFireAndForget(CvpEventBusHandler handler, CloudEvent event) {
        Objects.requireNonNull(handler, "handler must not be null");
        Objects.requireNonNull(event, "event must not be null");

        try (EventMdcContext.Scope ignored = EventMdcContext.open(event)) {
            switch (handler) {
                case CvpEventHandler raw -> raw.handle(event);
                case TypedCvpEventHandler<?> typed -> invokeTyped(typed, event);
                case DurableCvpEventHandler ignoredDurable -> throw new EventBusException(
                        "DurableCvpEventHandler " + handler.getClass().getName()
                                + " cannot be invoked in fire-and-forget mode without AckContext");
                case DurableTypedCvpEventHandler<?> ignoredDurableTyped -> throw new EventBusException(
                        "DurableTypedCvpEventHandler " + handler.getClass().getName()
                                + " cannot be invoked in fire-and-forget mode without AckContext");
                default -> throw new EventBusException(
                        "Unsupported CvpEventBusHandler implementation: " + handler.getClass().getName());
            }
        }
    }

    /**
     * Dispatches a durable {@link CloudEvent} with explicit {@link AckContext}.
     *
     * @param handler target handler (supports both durable and non-durable handler interfaces)
     * @param event   incoming CloudEvent
     * @param ack     broker acknowledgment context
     */
    public void dispatchDurable(CvpEventBusHandler handler, CloudEvent event, AckContext ack) {
        Objects.requireNonNull(handler, "handler must not be null");
        Objects.requireNonNull(event, "event must not be null");
        Objects.requireNonNull(ack, "ack must not be null");

        try (EventMdcContext.Scope ignored = EventMdcContext.open(event)) {
            switch (handler) {
                case DurableCvpEventHandler durableRaw -> durableRaw.handle(event, ack);
                case DurableTypedCvpEventHandler<?> durableTyped -> invokeDurableTyped(durableTyped, event, ack);
                case CvpEventHandler raw -> raw.handle(event);
                case TypedCvpEventHandler<?> typed -> invokeTyped(typed, event);
                default -> throw new EventBusException(
                        "Unsupported CvpEventBusHandler implementation: " + handler.getClass().getName());
            }
        }
    }

    private <T> void invokeTyped(TypedCvpEventHandler<T> handler, CloudEvent event) {
        T payload = serializer.deserializeData(event, handler.payloadType());
        handler.handle(event, payload);
    }

    private <T> void invokeDurableTyped(DurableTypedCvpEventHandler<T> handler, CloudEvent event, AckContext ack) {
        T payload = serializer.deserializeData(event, handler.payloadType());
        handler.handle(event, payload, ack);
    }
}
