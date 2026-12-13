package com.convpack.eventbus.v2.broker.nats;

import com.convpack.eventbus.v2.api.CvpEventBusSubject;
import com.convpack.eventbus.v2.api.CvpEventHandler;
import org.springframework.util.ClassUtils;

import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Translates validated {@link CvpEventBusSubject} instances into NATS subjects and
 * deterministic, NATS-safe JetStream stream names, durable consumer names, and queue groups.
 */
public final class NatsSubjectMapper {

    private static final Pattern VALID_NATS_TOKEN = Pattern.compile("^[A-Za-z0-9_\\-*>$]+$");

    private NatsSubjectMapper() {
    }

    /**
     * Converts a {@link CvpEventBusSubject} into a validated NATS subscribe subject
     * (wildcards {@code *} and terminal {@code >} allowed).
     */
    public static String toSubscribeSubject(CvpEventBusSubject subject) {
        return mapAndValidate(subject, true);
    }

    /**
     * Converts a {@link CvpEventBusSubject} into a validated NATS publish subject
     * (wildcards rejected).
     */
    public static String toPublishSubject(CvpEventBusSubject subject) {
        return mapAndValidate(subject, false);
    }

    /**
     * Derives a deterministic, NATS JetStream-compliant stream name (alphanumeric + underscore)
     * from a logical base subject (e.g. {@code "cvp.orders.created"} → {@code "CVP_ORDERS_CREATED"}).
     */
    public static String deriveStreamName(CvpEventBusSubject baseSubject) {
        Objects.requireNonNull(baseSubject, "baseSubject must not be null");
        String sanitized = sanitizeIdentifier(baseSubject.canonicalName()).toUpperCase(Locale.ROOT);
        return sanitized.isEmpty() ? "CVP_EVENTBUS_STREAM" : "CVP_" + sanitized;
    }

    /**
     * Derives a deterministic, NATS JetStream-compliant durable consumer name for a handler
     * and optional partition index.
     */
    public static String deriveDurableName(
            CvpEventHandler handler,
            CvpEventBusSubject baseSubject,
            int partitionIndex,
            int totalPartitions
    ) {
        Objects.requireNonNull(handler, "handler must not be null");
        Objects.requireNonNull(baseSubject, "baseSubject must not be null");
        String simpleName = sanitizeIdentifier(ClassUtils.getUserClass(handler).getSimpleName());
        if (simpleName.isEmpty()) {
            simpleName = "handler";
        }
        String subjectPart = sanitizeIdentifier(baseSubject.canonicalName());
        String base = simpleName + "_" + subjectPart;
        return totalPartitions > 1 ? base + "_p" + partitionIndex : base;
    }

    /**
     * Derives a deterministic Core NATS load-balancing queue group name for a multi-instance
     * non-durable handler.
     */
    public static String deriveQueueGroup(CvpEventHandler handler, CvpEventBusSubject targetSubject) {
        Objects.requireNonNull(handler, "handler must not be null");
        Objects.requireNonNull(targetSubject, "targetSubject must not be null");
        String simpleName = sanitizeIdentifier(ClassUtils.getUserClass(handler).getSimpleName());
        if (simpleName.isEmpty()) {
            simpleName = "handler";
        }
        return "cvp-q-" + simpleName + "-" + sanitizeIdentifier(targetSubject.canonicalName());
    }

    /**
     * Returns {@code true} if {@code candidateSubject} is already matched by at least one
     * subject or wildcard pattern ({@code *} single-token, {@code >} trailing multi-token)
     * in {@code existingPatterns}.
     *
     * <p>Used when {@link NatsDurableEventConsumerManager} checks whether partition or DLQ
     * subjects are already owned by a stream declared via {@code CvpNatsStreamInitializerManager}
     * (for example, {@code cvp.orders.>} already covers {@code cvp.orders.created.partition.0}
     * and {@code cvp.orders.created.dlq}), avoiding JetStream subject-overlap errors.
     */
    public static boolean isCoveredBy(String candidateSubject, java.util.Collection<String> existingPatterns) {
        Objects.requireNonNull(candidateSubject, "candidateSubject must not be null");
        if (existingPatterns == null || existingPatterns.isEmpty()) {
            return false;
        }
        for (String pattern : existingPatterns) {
            if (pattern != null && matchesPattern(candidateSubject, pattern)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Evaluates NATS subject matching semantics between a concrete (or wildcard) {@code subject}
     * and a JetStream stream {@code pattern} ({@code *} matches one token, trailing {@code >}
     * matches one or more tokens).
     */
    public static boolean matchesPattern(String subject, String pattern) {
        if (subject == null || pattern == null) {
            return false;
        }
        if (subject.equals(pattern)) {
            return true;
        }
        String[] subTokens = subject.split("\\.");
        String[] patTokens = pattern.split("\\.");

        int i = 0;
        while (i < patTokens.length) {
            String pat = patTokens[i];
            if (">".equals(pat)) {
                return subTokens.length > i;
            }
            if (i >= subTokens.length) {
                return false;
            }
            if (!"*".equals(pat) && !pat.equals(subTokens[i])) {
                return false;
            }
            i++;
        }
        return i == subTokens.length;
    }

    /**
     * Sanitizes any string into a valid NATS identifier ({@code [A-Za-z0-9_-]}).
     */
    public static String sanitizeIdentifier(String raw) {
        if (raw == null || raw.isBlank()) {
            return "";
        }
        StringBuilder sb = new StringBuilder(raw.length());
        for (int i = 0; i < raw.length(); i++) {
            char c = raw.charAt(i);
            if ((c >= 'a' && c <= 'z')
                    || (c >= 'A' && c <= 'Z')
                    || (c >= '0' && c <= '9')
                    || c == '_'
                    || c == '-') {
                sb.append(c);
            } else {
                sb.append('_');
            }
        }
        return sb.toString();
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
            if (!VALID_NATS_TOKEN.matcher(token).matches()) {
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
        return String.join(".", segments);
    }
}
