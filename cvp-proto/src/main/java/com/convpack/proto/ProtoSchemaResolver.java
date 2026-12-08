package com.convpack.proto;

import com.google.protobuf.Descriptors;
import com.google.protobuf.Message;
import com.google.protobuf.MessageLite;

import java.lang.reflect.Method;
import java.net.URI;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Resolves canonical Protobuf schema identifiers and {@code dataschema} URIs
 * (formatted as {@code urn:protobuf:<descriptor.fullName>}) for generated
 * Protobuf message types.
 *
 * <p>Thread-safe and caches descriptor resolutions per class.
 */
public final class ProtoSchemaResolver {

    public static final String URN_PREFIX = "urn:protobuf:";

    private static final ProtoSchemaResolver DEFAULT_INSTANCE = new ProtoSchemaResolver();

    private final ConcurrentMap<Class<?>, Optional<String>> fullNameCache = new ConcurrentHashMap<>();

    /**
     * Returns the shared default {@link ProtoSchemaResolver}.
     *
     * @return singleton resolver
     */
    public static ProtoSchemaResolver getDefault() {
        return DEFAULT_INSTANCE;
    }

    /**
     * Resolves the Protobuf descriptor full name (e.g. {@code convpack.events.v1.OrderCreatedEvent})
     * for a message instance, when available (full {@link Message} types).
     *
     * @param message Protobuf message instance
     * @return descriptor full name if available
     */
    public Optional<String> resolveFullName(MessageLite message) {
        Objects.requireNonNull(message, "message must not be null");
        if (message instanceof Message fullMessage) {
            Descriptors.Descriptor descriptor = fullMessage.getDescriptorForType();
            if (descriptor != null && descriptor.getFullName() != null && !descriptor.getFullName().isBlank()) {
                return Optional.of(descriptor.getFullName());
            }
        }
        return resolveFullName(message.getClass());
    }

    /**
     * Resolves and caches the Protobuf descriptor full name for a message class.
     *
     * @param messageType Protobuf class
     * @return descriptor full name if available
     */
    public Optional<String> resolveFullName(Class<? extends MessageLite> messageType) {
        Objects.requireNonNull(messageType, "messageType must not be null");
        return fullNameCache.computeIfAbsent(messageType, ProtoSchemaResolver::inspectFullName);
    }

    /**
     * Resolves a CloudEvents-compatible {@code dataschema} {@link URI} for the given message.
     *
     * @param message Protobuf message instance
     * @return {@code urn:protobuf:<fullName>} URI if the message exposes a descriptor
     */
    public Optional<URI> resolveDataSchemaUri(MessageLite message) {
        return resolveFullName(message).map(fullName -> URI.create(URN_PREFIX + fullName));
    }

    /**
     * Resolves a CloudEvents-compatible {@code dataschema} {@link URI} for the given message class.
     *
     * @param messageType Protobuf class
     * @return {@code urn:protobuf:<fullName>} URI if available
     */
    public Optional<URI> resolveDataSchemaUri(Class<? extends MessageLite> messageType) {
        return resolveFullName(messageType).map(fullName -> URI.create(URN_PREFIX + fullName));
    }

    private static Optional<String> inspectFullName(Class<?> type) {
        if (!Message.class.isAssignableFrom(type)) {
            return Optional.empty();
        }
        try {
            Method getDescriptor = type.getMethod("getDescriptor");
            Object descriptorObj = getDescriptor.invoke(null);
            if (descriptorObj instanceof Descriptors.Descriptor descriptor
                    && descriptor.getFullName() != null
                    && !descriptor.getFullName().isBlank()) {
                return Optional.of(descriptor.getFullName());
            }
            return Optional.empty();
        } catch (ReflectiveOperationException ex) {
            return Optional.empty();
        }
    }
}
