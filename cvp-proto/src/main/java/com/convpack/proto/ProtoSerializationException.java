package com.convpack.proto;

/**
 * Unchecked exception thrown when a Protobuf message cannot be serialized,
 * deserialized, or resolved via {@link ProtoParserRegistry}.
 */
public class ProtoSerializationException extends RuntimeException {

    public ProtoSerializationException(String message) {
        super(message);
    }

    public ProtoSerializationException(String message, Throwable cause) {
        super(message, cause);
    }
}
