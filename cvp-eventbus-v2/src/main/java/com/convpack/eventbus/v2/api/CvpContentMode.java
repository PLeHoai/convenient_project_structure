package com.convpack.eventbus.v2.api;

/**
 * CloudEvents v1.0 transport content mode.
 *
 * <ul>
 *   <li>{@link #BINARY} (default): CloudEvents attributes are placed in broker headers
 *       ({@code ce-*}), and the serialized domain payload occupies the message body.</li>
 *   <li>{@link #STRUCTURED}: The complete CloudEvent envelope is serialized into the
 *       message body with {@code Content-Type: application/cloudevents+json} or
 *       {@code application/cloudevents+protobuf}.</li>
 * </ul>
 */
public enum CvpContentMode {
    BINARY,
    STRUCTURED
}
