# 05. Graceful SmartLifecycle Shutdown & In-Flight Drain

Traces how Spring Boot stops `CvpEventBusLifecycle` before closing broker connections, halts new JetStream Pull fetches, drains Core NATS dispatchers, waits for all in-flight Virtual Thread handlers to complete up to `shutdownDrainTimeout`, and cleanly closes resources without pinning threads.

## Sequence Diagram

```mermaid
sequenceDiagram
    autonumber

    box rgb(248, 250, 252) Spring Shutdown & Lifecycle
        participant Spring as Spring ApplicationContext
        participant Life as CvpEventBusLifecycle
    end

    box rgb(239, 246, 255) Broker Containers & Executor
        participant NatsCont as NatsEventConsumerContainer
        participant Exec as Virtual Thread Executor
        participant Console as ConsoleEventBus
    end

    box rgb(241, 245, 249) NATS Client & Server
        participant Consumers as JetStream Consumers / Core Dispatchers
        participant Conn as NATS Connection
    end

    Spring->>Life: stop(callback) [Runs before Connection destroyMethod="close"]
    activate Life
    Life->>Life: lock.lock() [ReentrantLock]
    Life->>Life: running.compareAndSet(true, false)

    Life->>NatsCont: stop(shutdownDrainTimeout)
    activate NatsCont
    NatsCont->>NatsCont: lifecycleLock.lock() [ReentrantLock]
    NatsCont->>NatsCont: running.compareAndSet(true, false)

    loop Each JetStream MessageConsumer
        NatsCont->>Consumers: consumer.stop()
        Note right of Consumers: Stops pulling new messages immediately
    end

    loop Each Core NATS Dispatcher
        NatsCont->>Consumers: coreDispatcher.drain(drainTimeout)
        Note right of Consumers: Flushes buffered Core subscriptions
    end

    loop While inFlight > 0 before drain deadline
        NatsCont->>NatsCont: awaitInFlightDrain() [25ms sleep intervals]
        Exec-->>NatsCont: Active Virtual Thread handlers finish and ack/nack
    end

    loop Each JetStream MessageConsumer
        NatsCont->>Consumers: consumer.close()
    end

    NatsCont->>Exec: virtualExecutor.shutdown()
    NatsCont->>Exec: awaitTermination(drainTimeout)
    alt Tasks still stuck past timeout
        NatsCont->>Exec: virtualExecutor.shutdownNow()
    end

    NatsCont->>NatsCont: lifecycleLock.unlock()
    NatsCont-->>Life: Stopped cleanly (remaining in-flight logged)
    deactivate NatsCont

    opt ConsoleEventBus present
        Life->>Console: clear()
    end

    Life->>Life: lock.unlock()
    Life->>Spring: callback.run()
    deactivate Life

    Spring->>Conn: connection.close() [Bean destroyMethod]
    Conn-->>Spring: Closed
```

## Participating Layers & Classes

| Layer | Java Classes | Key Responsibility |
| --- | --- | --- |
| Spring Lifecycle | `CvpEventBusLifecycle` (`SmartLifecycle`) | High phase (`MAX_VALUE - 100`) guarantees consumers drain before broker connections close |
| Broker Container | `NatsEventConsumerContainer` | Coordinates `ReentrantLock` shutdown, stops pull loops, awaits `inFlight == 0`, closes consumers |
| Concurrency | `Executors.newVirtualThreadPerTaskExecutor()` | Executes bounded handler tasks without pinning carrier threads |
| Connection Lifecycle | `CvpEventBusAutoConfiguration` (`@Bean(destroyMethod = "close")`) | Closes the underlying NATS `Connection` cleanly after lifecycle drain completes |
