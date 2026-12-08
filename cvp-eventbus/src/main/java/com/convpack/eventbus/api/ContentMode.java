package com.convpack.eventbus.api;

/**
 * CloudEvents v1.0 wire content mode for broker transport bindings.
 *
 * <ul>
 *   <li>{@link #BINARY}: CloudEvents attributes are mapped to broker headers (e.g. {@code ce-*}),
 *       and the message body carries only the serialized domain payload bytes.</li>
 *   <li>{@link #STRUCTURED}: The entire CloudEvent envelope and payload are encoded together
 *       in the message body using {@code application/cloudevents+json} or
 *       {@code application/cloudevents+protobuf}.</li>
 * </ul>
 */
public enum ContentMode {
    BINARY,
    STRUCTURED
}
