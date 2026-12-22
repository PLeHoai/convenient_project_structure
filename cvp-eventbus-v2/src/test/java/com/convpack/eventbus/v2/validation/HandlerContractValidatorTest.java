package com.convpack.eventbus.v2.validation;

import com.convpack.eventbus.v2.api.CvpBrokerType;
import com.convpack.eventbus.v2.api.CvpEventBusSubject;
import com.convpack.eventbus.v2.api.CvpEventBusSubjects;
import com.convpack.eventbus.v2.api.CvpEventHandler;
import com.convpack.eventbus.v2.api.RawEvent;
import com.convpack.eventbus.v2.api.exception.CvpInvalidEventHandlerException;
import io.cloudevents.CloudEvent;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class HandlerContractValidatorTest {

    private static final CvpEventBusSubject SAMPLE_SUBJECT = CvpEventBusSubjects.from("cvp.test.events");

    @Test
    void validCloudEventHandlerPasses() {
        CvpEventHandler handler = new CvpEventHandler() {
            @Override
            public CvpBrokerType handlerType() {
                return CvpBrokerType.NATS;
            }

            @Override
            public CvpEventBusSubject subject() {
                return SAMPLE_SUBJECT;
            }

            @Override
            public List<CloudEvent> handle(List<CloudEvent> events) {
                return null;
            }
        };

        assertThatCode(() -> HandlerContractValidator.validate(handler)).doesNotThrowAnyException();
    }

    @Test
    void validRawEventHandlerPasses() {
        CvpEventHandler handler = new CvpEventHandler() {
            @Override
            public CvpBrokerType handlerType() {
                return CvpBrokerType.NATS;
            }

            @Override
            public CvpEventBusSubject subject() {
                return SAMPLE_SUBJECT;
            }

            @Override
            public boolean useCloudEvent() {
                return false;
            }

            @Override
            public List<RawEvent> handleRaw(List<RawEvent> events) {
                return null;
            }
        };

        assertThatCode(() -> HandlerContractValidator.validate(handler)).doesNotThrowAnyException();
    }

    @Test
    void cloudEventHandlerWithoutHandleOverrideThrowsCvpInvalidEventHandlerException() {
        CvpEventHandler broken = new CvpEventHandler() {
            @Override
            public CvpBrokerType handlerType() {
                return CvpBrokerType.NATS;
            }

            @Override
            public CvpEventBusSubject subject() {
                return SAMPLE_SUBJECT;
            }

            @Override
            public List<RawEvent> handleRaw(List<RawEvent> events) {
                return null;
            }
        };

        assertThatThrownBy(() -> HandlerContractValidator.validate(broken))
                .isInstanceOf(CvpInvalidEventHandlerException.class)
                .hasMessageContaining("useCloudEvent()=true")
                .hasMessageContaining("handle(List<CloudEvent>)");
    }

    @Test
    void rawEventHandlerWithoutHandleRawOverrideThrowsCvpInvalidEventHandlerException() {
        CvpEventHandler broken = new CvpEventHandler() {
            @Override
            public CvpBrokerType handlerType() {
                return CvpBrokerType.NATS;
            }

            @Override
            public CvpEventBusSubject subject() {
                return SAMPLE_SUBJECT;
            }

            @Override
            public boolean useCloudEvent() {
                return false;
            }

            @Override
            public List<CloudEvent> handle(List<CloudEvent> events) {
                return null;
            }
        };

        assertThatThrownBy(() -> HandlerContractValidator.validate(broken))
                .isInstanceOf(CvpInvalidEventHandlerException.class)
                .hasMessageContaining("useCloudEvent()=false")
                .hasMessageContaining("handleRaw(List<RawEvent>)");
    }

    @Test
    void invalidNumericAndDurationConfigurationFailsValidation() {
        CvpEventHandler badMaxDeliver = new CvpEventHandler() {
            @Override
            public CvpBrokerType handlerType() {
                return CvpBrokerType.NATS;
            }

            @Override
            public CvpEventBusSubject subject() {
                return SAMPLE_SUBJECT;
            }

            @Override
            public int maxDeliver() {
                return 0;
            }

            @Override
            public List<CloudEvent> handle(List<CloudEvent> events) {
                return null;
            }
        };

        assertThatThrownBy(() -> HandlerContractValidator.validate(badMaxDeliver))
                .isInstanceOf(CvpInvalidEventHandlerException.class)
                .hasMessageContaining("maxDeliver");

        CvpEventHandler negativeDelay = new CvpEventHandler() {
            @Override
            public CvpBrokerType handlerType() {
                return CvpBrokerType.NATS;
            }

            @Override
            public CvpEventBusSubject subject() {
                return SAMPLE_SUBJECT;
            }

            @Override
            public Duration consumeDelay() {
                return Duration.ofSeconds(-1);
            }

            @Override
            public List<CloudEvent> handle(List<CloudEvent> events) {
                return null;
            }
        };

        assertThatThrownBy(() -> HandlerContractValidator.validate(negativeDelay))
                .isInstanceOf(CvpInvalidEventHandlerException.class)
                .hasMessageContaining("consumeDelay");
    }
}
