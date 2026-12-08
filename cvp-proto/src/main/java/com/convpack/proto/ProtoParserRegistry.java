package com.convpack.proto;

import com.google.protobuf.MessageLite;
import com.google.protobuf.Parser;

import java.lang.reflect.Method;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Thread-safe registry caching Protobuf {@link Parser} instances per generated
 * {@link MessageLite} class to avoid repeated reflective lookups on the hot path.
 *
 * <p>Consuming modules (such as {@code cvp-eventbus}) reuse this registry to
 * deserialize wire payloads into Java classes generated from {@code resources/event-proto}.
 */
public final class ProtoParserRegistry {

    private static final ProtoParserRegistry DEFAULT_INSTANCE = new ProtoParserRegistry();

    private final ConcurrentMap<Class<? extends MessageLite>, Parser<? extends MessageLite>> cache =
            new ConcurrentHashMap<>();

    /**
     * Returns the shared default {@link ProtoParserRegistry} instance.
     *
     * @return singleton registry instance
     */
    public static ProtoParserRegistry getDefault() {
        return DEFAULT_INSTANCE;
    }

    /**
     * Resolves and caches the {@link Parser} for the given Protobuf message class.
     *
     * @param messageType concrete generated Protobuf class implementing {@link MessageLite}
     * @param <T>         Protobuf message type
     * @return cached Protobuf {@link Parser}
     * @throws ProtoSerializationException if the class does not expose a valid static {@code parser()}
     *                                     or {@code getDefaultInstance()} method
     */
    @SuppressWarnings("unchecked")
    public <T extends MessageLite> Parser<T> getParser(Class<T> messageType) {
        Objects.requireNonNull(messageType, "messageType must not be null");
        return (Parser<T>) cache.computeIfAbsent(messageType, ProtoParserRegistry::resolveParser);
    }

    /**
     * Explicitly registers a parser for a Protobuf message class, bypassing reflective discovery.
     *
     * @param messageType concrete generated Protobuf class
     * @param parser      Protobuf parser instance
     * @param <T>         Protobuf message type
     */
    public <T extends MessageLite> void register(Class<T> messageType, Parser<T> parser) {
        Objects.requireNonNull(messageType, "messageType must not be null");
        Objects.requireNonNull(parser, "parser must not be null");
        cache.put(messageType, parser);
    }

    /**
     * Returns whether a parser is currently cached for the given class.
     *
     * @param messageType Protobuf class to inspect
     * @return {@code true} if cached
     */
    public boolean isCached(Class<? extends MessageLite> messageType) {
        Objects.requireNonNull(messageType, "messageType must not be null");
        return cache.containsKey(messageType);
    }

    private static Parser<? extends MessageLite> resolveParser(Class<? extends MessageLite> messageType) {
        try {
            Method parserMethod = messageType.getMethod("parser");
            Object result = parserMethod.invoke(null);
            if (result instanceof Parser<?> parser) {
                @SuppressWarnings("unchecked")
                Parser<? extends MessageLite> typed = (Parser<? extends MessageLite>) parser;
                return typed;
            }
        } catch (NoSuchMethodException ignored) {
            // Fall back to getDefaultInstance().getParserForType()
        } catch (ReflectiveOperationException ex) {
            throw new ProtoSerializationException(
                    "Failed to invoke static parser() on Protobuf type " + messageType.getName(), ex);
        }

        try {
            Method defaultInstanceMethod = messageType.getMethod("getDefaultInstance");
            Object instance = defaultInstanceMethod.invoke(null);
            if (instance instanceof MessageLite messageLite) {
                return messageLite.getParserForType();
            }
            throw new ProtoSerializationException(
                    "getDefaultInstance() on " + messageType.getName() + " did not return a MessageLite");
        } catch (ReflectiveOperationException ex) {
            throw new ProtoSerializationException(
                    "Cannot resolve Protobuf Parser for class " + messageType.getName(), ex);
        }
    }
}
