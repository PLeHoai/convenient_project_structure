package com.convpack.eventbus.broker.nats;

import com.convpack.eventbus.api.CvpEventBusSubject;

import java.util.List;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Translates logical {@link CvpEventBusSubject} instances into validated NATS subjects.
 *
 * <p>NATS subjects are dot-delimited tokens without whitespace. Subscriptions may include
 * single-token ({@code *}) or multi-token terminal ({@code >}) wildcards, while publish
 * destinations must be concrete subjects without wildcards.
 */
public final class NatsSubjectMapper {

    private static final Pattern VALID_TOKEN = Pattern.compile("^[A-Za-z0-9_\\-*>$]+$");

    private NatsSubjectMapper() {
    }

    /**
     * Converts a {@link CvpEventBusSubject} into a validated NATS subscription subject
     * (wildcards {@code *} and terminal {@code >} are allowed).
     *
     * @param subject logical event bus subject
     * @return validated NATS subject string
     */
    public static String toSubscribeSubject(CvpEventBusSubject subject) {
        return mapAndValidate(subject, true);
    }

    /**
     * Converts a {@link CvpEventBusSubject} into a validated NATS publish subject
     * (wildcards are rejected).
     *
     * @param subject logical event bus subject
     * @return validated concrete NATS subject string
     */
    public static String toPublishSubject(CvpEventBusSubject subject) {
        return mapAndValidate(subject, false);
    }

    private static String mapAndValidate(CvpEventBusSubject subject, boolean allowWildcards) {
        Objects.requireNonNull(subject, "subject must not be null");
        List<String> segments = subject.segments();
        if (segments.isEmpty()) {
            throw new IllegalArgumentException("NATS subject must contain at least one token");
        }
        for (int i = 0; i < segments.size(); i++) {
            String token = segments.get(i).trim();
            if (token.isEmpty()) {
                throw new IllegalArgumentException(
                        "NATS subject contains an empty token: '" + subject.canonicalName() + "'");
            }
            if (!VALID_TOKEN.matcher(token).matches()) {
                throw new IllegalArgumentException(
                        "Invalid NATS subject token '" + token + "' in '" + subject.canonicalName() + "'");
            }
            boolean isWildcard = "*".equals(token) || ">".equals(token);
            if (isWildcard && !allowWildcards) {
                throw new IllegalArgumentException(
                        "Wildcard token '" + token + "' is not allowed for NATS publish destination '"
                                + subject.canonicalName() + "'");
            }
            if (">".equals(token) && i != segments.size() - 1) {
                throw new IllegalArgumentException(
                        "NATS '>' wildcard must be the final token in '" + subject.canonicalName() + "'");
            }
        }
        return String.join(".", segments.stream().map(String::trim).toList());
    }
}
