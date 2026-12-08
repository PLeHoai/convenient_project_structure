package com.convpack.eventbus.broker.kafka;

import com.convpack.eventbus.api.CvpEventBusSubject;

import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Translates logical {@link CvpEventBusSubject} instances into valid Apache Kafka topic names.
 *
 * <p>Kafka topics permit ASCII alphanumerics, {@code '.'}, {@code '_'}, and {@code '-'},
 * up to 249 characters, and cannot be {@code "."} or {@code ".."}.
 */
public final class KafkaSubjectMapper {

    private static final int MAX_TOPIC_LENGTH = 249;
    private static final Pattern VALID_TOPIC = Pattern.compile("^[A-Za-z0-9._-]+$");

    private KafkaSubjectMapper() {
    }

    /**
     * Converts a {@link CvpEventBusSubject} into a validated Kafka topic name.
     *
     * @param subject logical event bus subject
     * @return validated Kafka topic string
     */
    public static String toKafkaTopic(CvpEventBusSubject subject) {
        Objects.requireNonNull(subject, "subject must not be null");
        String topic = String.join(".", subject.segments().stream().map(String::trim).toList());
        if (topic.isEmpty() || ".".equals(topic) || "..".equals(topic)) {
            throw new IllegalArgumentException("Invalid Kafka topic name derived from '" + subject.canonicalName() + "'");
        }
        if (topic.length() > MAX_TOPIC_LENGTH) {
            throw new IllegalArgumentException(
                    "Kafka topic name exceeds 249 characters: '" + topic + "'");
        }
        if (!VALID_TOPIC.matcher(topic).matches()) {
            throw new IllegalArgumentException(
                    "Kafka topic name contains unsupported characters (wildcards are not valid Kafka topics): '"
                            + topic + "'");
        }
        return topic;
    }
}
