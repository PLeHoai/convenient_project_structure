package com.convpack.proto;

import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.MessageLite;
import com.google.protobuf.Parser;

import java.util.Objects;

/**
 * Stateless, thread-safe codec for encoding and decoding Protobuf {@link MessageLite}
 * payloads backed by {@link ProtoParserRegistry}.
 */
public final class ProtoCodec {

    private final ProtoParserRegistry parserRegistry;

    /**
     * Creates a {@link ProtoCodec} using {@link ProtoParserRegistry#getDefault()}.
     */
    public ProtoCodec() {
        this(ProtoParserRegistry.getDefault());
    }

    /**
     * Creates a {@link ProtoCodec} backed by the provided parser registry.
     *
     * @param parserRegistry registry caching Protobuf parsers
     */
    public ProtoCodec(ProtoParserRegistry parserRegistry) {
        this.parserRegistry = Objects.requireNonNull(parserRegistry, "parserRegistry must not be null");
    }

    /**
     * Serializes a Protobuf message to wire bytes.
     *
     * @param message Protobuf message to serialize
     * @return encoded Protobuf bytes
     */
    public byte[] toBytes(MessageLite message) {
        Objects.requireNonNull(message, "message must not be null");
        return message.toByteArray();
    }

    /**
     * Deserializes wire bytes into the target Protobuf message class.
     *
     * @param bytes       raw Protobuf wire bytes
     * @param messageType target generated Protobuf class
     * @param <T>         Protobuf message type
     * @return decoded message instance
     * @throws ProtoSerializationException if {@code bytes} are malformed or incompatible
     */
    public <T extends MessageLite> T fromBytes(byte[] bytes, Class<T> messageType) {
        Objects.requireNonNull(bytes, "bytes must not be null");
        Objects.requireNonNull(messageType, "messageType must not be null");
        Parser<T> parser = parserRegistry.getParser(messageType);
        try {
            return parser.parseFrom(bytes);
        } catch (InvalidProtocolBufferException ex) {
            throw new ProtoSerializationException(
                    "Failed to parse Protobuf payload into " + messageType.getName(), ex);
        }
    }

    /**
     * Returns the underlying {@link ProtoParserRegistry}.
     *
     * @return parser registry
     */
    public ProtoParserRegistry parserRegistry() {
        return parserRegistry;
    }
}
