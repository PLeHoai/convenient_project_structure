# 01. Startup, HandlerConfigCustomizer, & Stream Provisioning

Traces how Spring Boot auto-configures `cvp-eventbus`, discovers application `CvpEventBusHandler` beans, invokes each handler's `CvpHandlerConfigCustomizer.apply()` to convert `CvpEventBusSubject` into a broker-native destination, auto-provisions JetStream streams, and starts Core NATS dispatchers and JetStream Pull consumers.

## Sequence Diagram

```mermaid
sequenceDiagram
    autonumber

    box rgb(248, 250, 252) Application & Spring Boot
        participant Spring as Spring ApplicationContext
        participant AutoCfg as CvpEventBusAutoConfiguration
        participant Handler as CvpEventBusHandler Bean
        participant Life as CvpEventBusLifecycle
    end

    box rgb(239, 246, 255) NATS Customizer & Container
        participant Cust as NatsHandlerConfigCustomizer
        participant Mapper as NatsSubjectMapper
        participant Cont as NatsEventConsumerContainer
    end

    box rgb(241, 245, 249) NATS Server
        participant Nats as NATS Core / JetStream
    end

    Spring->>AutoCfg: Bind EventBusProperties (@Validated cvp.eventbus)
    AutoCfg->>AutoCfg: Wire ProtoCodec, CompositeEventSerializer, CloudEventFactory
    AutoCfg->>Nats: Nats.connect(Options)
    Nats-->>AutoCfg: Connection
    AutoCfg->>Life: new CvpEventBusLifecycle(handlers, natsContainer, consoleBus)

    Spring->>Life: start() [SmartLifecycle phase = MAX_VALUE - 100]
    activate Life
    Life->>Life: lock.lock() [ReentrantLock]
    opt ConsoleEventBus present
        Life->>Life: consoleEventBus.registerHandlers(handlers)
    end
    Life->>Cont: start(handlers)
    activate Cont
    Cont->>Cont: Executors.newVirtualThreadPerTaskExecutor()

    loop For each NATS CvpEventBusHandler bean
        Cont->>Handler: getConfigCustomizer()
        Handler-->>Cont: NatsHandlerConfigCustomizer (@Builder)
        Cont->>Cust: apply()
        activate Cust
        Cust->>Mapper: toSubscribeSubject(subject)
        Mapper-->>Cust: resolvedDestination (e.g. "cvp.orders.created")
        opt dlqSubject != null
            Cust->>Mapper: toPublishSubject(dlqSubject)
            Mapper-->>Cust: validated concrete DLQ subject
        end
        alt durable == true
            Cust->>Cust: Build ConsumerConfiguration (AckPolicy.Explicit)
        end
        Cust-->>Cont: immutable NatsHandlerConfig
        deactivate Cust

        alt config.durable() == false (Fire-and-Forget)
            Cont->>Nats: connection.createDispatcher(msg -> submitBounded(...))
            opt queueGroup present
                Cont->>Nats: dispatcher.subscribe(subject, queueGroup)
            end
        else config.durable() == true (JetStream Pull)
            opt config.autoProvisionStream() == true
                Cont->>Nats: jsm.getStreamInfo(streamName)
                alt Stream missing (err 10059)
                    Cont->>Nats: jsm.addStream(StreamConfiguration)
                else Missing subject/DLQ
                    Cont->>Nats: jsm.updateStream(mergedSubjects)
                end
            end
            Cont->>Nats: connection.getStreamContext(streamName)
            Cont->>Nats: streamContext.createOrUpdateConsumer(consumerConfig)
            Nats-->>Cont: ConsumerContext
            Cont->>Nats: consumerContext.consume(ConsumeOptions, msg -> submitBounded(...))
            Nats-->>Cont: MessageConsumer
        end
    end

    Cont-->>Life: started (coreDispatchers + jetStreamConsumers active)
    deactivate Cont
    Life->>Life: lock.unlock()
    deactivate Life
```

## Participating Layers & Classes

| Layer | Java Classes | Key Responsibility |
| --- | --- | --- |
| Application | `CvpEventBusHandler`, `CvpEventBusSubject` | Declares logical subject, handler type, and customizer builder |
| Spring AutoConfig | `CvpEventBusAutoConfiguration`, `EventBusProperties`, `CvpEventBusLifecycle` | Wires beans with `@ConditionalOnMissingBean` and coordinates `SmartLifecycle` |
| Config Customizer | `NatsHandlerConfigCustomizer`, `NatsHandlerConfig`, `NatsSubjectMapper` | Validates constraints, translates `CvpEventBusSubject`, enforces `AckPolicy.Explicit` |
| Broker Container | `NatsEventConsumerContainer` | Auto-provisions streams and starts Core dispatchers & JetStream Pull consumers |
