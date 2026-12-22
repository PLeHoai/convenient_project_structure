package com.convpack.eventbus.v2.validation;

import com.convpack.eventbus.v2.api.CvpEventBusDurableStreamInitializer;
import com.convpack.eventbus.v2.api.CvpEventBusHandlerConfigCustomizer;
import com.convpack.eventbus.v2.api.CvpEventBusStreamConfigCustomizer;
import com.convpack.eventbus.v2.api.CvpEventBusSubject;
import com.convpack.eventbus.v2.api.CvpEventHandler;
import com.convpack.eventbus.v2.api.exception.CvpInvalidEventHandlerException;
import org.springframework.util.ClassUtils;

import java.lang.reflect.Method;
import java.time.Duration;
import java.util.List;
import java.util.Objects;

/**
 * Fail-fast startup validator enforcing {@link CvpEventHandler} and
 * {@link CvpEventBusDurableStreamInitializer} contracts before any broker resources are
 * provisioned or consumers started.
 *
 * <p>Checks:
 * <ul>
 *   <li>Required metadata: non-null {@code handlerType()} and {@code subject()}.</li>
 *   <li>Numeric &amp; duration invariants: {@code numberOfInstances >= 1}, {@code batchSize >= 1},
 *       {@code numberOfPartitions >= 1}, {@code maxDeliver >= 1}, non-negative {@code consumeDelay},
 *       and positive {@code idempotencyTtl}.</li>
 *   <li>Strict method-override enforcement:
 *     <ul>
 *       <li>When {@code useCloudEvent() == true}, the handler MUST override {@code handle(List<CloudEvent>)}.</li>
 *       <li>When {@code useCloudEvent() == false}, the handler MUST override {@code handleRaw(List<RawEvent>)}.</li>
 *     </ul>
 *   </li>
 *   <li>Optional {@link CvpEventBusHandlerConfigCustomizer} contract: verifies matching
 *       {@code brokerType()} and invokes {@code validate()}.</li>
 *   <li>Optional {@link CvpEventBusDurableStreamInitializer} contract: verifies non-null
 *       {@code brokerType()}, non-blank {@code streamName()}, non-empty {@code subjects()},
 *       and matching {@link CvpEventBusStreamConfigCustomizer#brokerType()} + {@code validate()}.</li>
 * </ul>
 */
public final class HandlerContractValidator {

    private HandlerContractValidator() {
    }

    /**
     * Validates a single {@link CvpEventHandler} instance, throwing {@link CvpInvalidEventHandlerException}
     * on any contract violation.
     *
     * @param handler handler bean to validate
     */
    public static void validate(CvpEventHandler handler) {
        Objects.requireNonNull(handler, "handler must not be null");
        Class<?> targetClass = ClassUtils.getUserClass(handler);
        String name = targetClass.getName();

        if (handler.handlerType() == null) {
            throw new CvpInvalidEventHandlerException(
                    "Handler " + name + " must return a non-null CvpBrokerType from handlerType()");
        }
        if (handler.subject() == null) {
            throw new CvpInvalidEventHandlerException(
                    "Handler " + name + " must return a non-null CvpEventBusSubject from subject()");
        }
        if (handler.numberOfInstances() < 1) {
            throw new CvpInvalidEventHandlerException(
                    "Handler " + name + " numberOfInstances() must be >= 1, got " + handler.numberOfInstances());
        }
        if (handler.batchSize() < 1) {
            throw new CvpInvalidEventHandlerException(
                    "Handler " + name + " batchSize() must be >= 1, got " + handler.batchSize());
        }
        if (handler.numberOfPartitions() < 1) {
            throw new CvpInvalidEventHandlerException(
                    "Handler " + name + " numberOfPartitions() must be >= 1, got " + handler.numberOfPartitions());
        }
        if (handler.maxDeliver() < 1) {
            throw new CvpInvalidEventHandlerException(
                    "Handler " + name + " maxDeliver() must be >= 1, got " + handler.maxDeliver());
        }
        Duration consumeDelay = handler.consumeDelay();
        if (consumeDelay == null || consumeDelay.isNegative()) {
            throw new CvpInvalidEventHandlerException(
                    "Handler " + name + " consumeDelay() must be non-null and non-negative, got " + consumeDelay);
        }
        Duration ttl = handler.idempotencyTtl();
        if (ttl == null || ttl.isZero() || ttl.isNegative()) {
            throw new CvpInvalidEventHandlerException(
                    "Handler " + name + " idempotencyTtl() must be positive, got " + ttl);
        }

        boolean overridesHandle = isMethodOverridden(targetClass, "handle");
        boolean overridesHandleRaw = isMethodOverridden(targetClass, "handleRaw");

        if (handler.useCloudEvent()) {
            if (!overridesHandle) {
                throw new CvpInvalidEventHandlerException(
                        "Handler " + name + " declares useCloudEvent()=true and MUST override handle(List<CloudEvent>)");
            }
        } else {
            if (!overridesHandleRaw) {
                throw new CvpInvalidEventHandlerException(
                        "Handler " + name + " declares useCloudEvent()=false and MUST override handleRaw(List<RawEvent>)");
            }
        }

        CvpEventBusHandlerConfigCustomizer customizer = handler.configCustomizer();
        if (customizer != null) {
            if (customizer.brokerType() == null) {
                throw new CvpInvalidEventHandlerException(
                        "Handler " + name + " configCustomizer() returned a null brokerType()");
            }
            if (customizer.brokerType() != handler.handlerType()) {
                throw new CvpInvalidEventHandlerException(
                        "Handler " + name + " declares handlerType=" + handler.handlerType()
                                + " but configCustomizer() targets " + customizer.brokerType());
            }
            try {
                customizer.validate();
            } catch (CvpInvalidEventHandlerException ex) {
                throw ex;
            } catch (RuntimeException ex) {
                throw new CvpInvalidEventHandlerException(
                        "Handler " + name + " configCustomizer() failed validation: " + ex.getMessage(), ex);
            }
        }
    }

    /**
     * Validates all discovered handlers in order.
     *
     * @param handlers list of handlers to validate
     */
    public static void validateAll(List<CvpEventHandler> handlers) {
        Objects.requireNonNull(handlers, "handlers must not be null");
        for (CvpEventHandler handler : handlers) {
            validate(handler);
        }
    }

    /**
     * Validates a single {@link CvpEventBusDurableStreamInitializer} instance.
     *
     * @param initializer stream initializer bean to validate
     */
    public static void validateStreamInitializer(CvpEventBusDurableStreamInitializer initializer) {
        Objects.requireNonNull(initializer, "initializer must not be null");
        String name = ClassUtils.getUserClass(initializer).getName();

        if (initializer.brokerType() == null) {
            throw new CvpInvalidEventHandlerException(
                    "StreamInitializer " + name + " must return a non-null CvpBrokerType from brokerType()");
        }
        if (initializer.streamName() == null || initializer.streamName().isBlank()) {
            throw new CvpInvalidEventHandlerException(
                    "StreamInitializer " + name + " must return a non-blank streamName()");
        }
        List<CvpEventBusSubject> subjects = initializer.subjects();
        if (subjects == null || subjects.isEmpty()) {
            throw new CvpInvalidEventHandlerException(
                    "StreamInitializer " + name + " must return at least one CvpEventBusSubject");
        }
        for (CvpEventBusSubject subject : subjects) {
            if (subject == null) {
                throw new CvpInvalidEventHandlerException(
                        "StreamInitializer " + name + " subjects() must not contain null entries");
            }
        }

        CvpEventBusStreamConfigCustomizer customizer = initializer.streamConfigCustomizer();
        if (customizer != null) {
            if (customizer.brokerType() == null) {
                throw new CvpInvalidEventHandlerException(
                        "StreamInitializer " + name + " streamConfigCustomizer() returned a null brokerType()");
            }
            if (customizer.brokerType() != initializer.brokerType()) {
                throw new CvpInvalidEventHandlerException(
                        "StreamInitializer " + name + " declares brokerType=" + initializer.brokerType()
                                + " but streamConfigCustomizer() targets " + customizer.brokerType());
            }
            try {
                customizer.validate();
            } catch (CvpInvalidEventHandlerException ex) {
                throw ex;
            } catch (RuntimeException ex) {
                throw new CvpInvalidEventHandlerException(
                        "StreamInitializer " + name + " streamConfigCustomizer() failed validation: "
                                + ex.getMessage(), ex);
            }
        }
    }

    /**
     * Validates all discovered durable stream initializers in order.
     *
     * @param initializers list of stream initializers to validate
     */
    public static void validateAllStreamInitializers(List<CvpEventBusDurableStreamInitializer> initializers) {
        Objects.requireNonNull(initializers, "initializers must not be null");
        for (CvpEventBusDurableStreamInitializer initializer : initializers) {
            validateStreamInitializer(initializer);
        }
    }

    /**
     * Returns whether {@code targetClass} (or any superclass/sub-interface other than
     * {@link CvpEventHandler} itself) provides a concrete override of {@code methodName(List)}.
     */
    static boolean isMethodOverridden(Class<?> targetClass, String methodName) {
        try {
            Method method = targetClass.getMethod(methodName, List.class);
            return method.getDeclaringClass() != CvpEventHandler.class;
        } catch (NoSuchMethodException ex) {
            throw new CvpInvalidEventHandlerException(
                    "Unable to inspect method '" + methodName + "(List)' on handler " + targetClass.getName(), ex);
        }
    }
}
