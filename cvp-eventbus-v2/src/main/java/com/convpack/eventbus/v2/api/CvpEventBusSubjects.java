package com.convpack.eventbus.v2.api;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Exclusive factory for constructing validated {@link CvpEventBusSubject} instances.
 *
 * <p>Because {@link CvpEventBusSubject} has a package-private constructor, every subject
 * used across {@code cvp-eventbus-v2} must flow through either:
 * <ul>
 *   <li>{@link #buildFrom(CvpEventBusSubjectPrefix, CvpEventBusSubject...)} — composes a
 *       domain prefix with one or more subject parts into a final canonical subject.</li>
 *   <li>{@link #from(String)} — creates a custom subject directly from a validated string.</li>
 *   <li>{@link #partitionOf(CvpEventBusSubject, int)} — derives a partitioned subject
 *       following the {@code <original_subject>.partition.<index>} convention.</li>
 *   <li>{@link #dlqOf(CvpEventBusSubject)} — derives a Dead-Letter Queue subject
 *       following the {@code <original_subject>.dlq} convention.</li>
 * </ul>
 */
public final class CvpEventBusSubjects {

    /** Reserved token appended before the partition index when partitioning subjects. */
    public static final String PARTITION_SEGMENT = "partition";

    /** Reserved suffix appended to derive a convention-based Dead-Letter Queue subject. */
    public static final String DLQ_SEGMENT = "dlq";

    private static final Pattern VALID_SEGMENT = Pattern.compile("^[A-Za-z0-9_\\-*>$]+$");

    private CvpEventBusSubjects() {
    }

    /**
     * Creates a validated {@link CvpEventBusSubject} from a raw dot-delimited string.
     *
     * @param rawSubject non-blank dot-delimited subject string (e.g. {@code "created"} or {@code "cvp.orders.created"})
     * @return immutable validated {@link CvpEventBusSubject}
     * @throws NullPointerException     if {@code rawSubject} is {@code null}
     * @throws IllegalArgumentException if {@code rawSubject} is blank or contains empty/invalid tokens
     */
    public static CvpEventBusSubject from(String rawSubject) {
        Objects.requireNonNull(rawSubject, "rawSubject must not be null");
        List<String> segments = parseAndValidateSegments(rawSubject, "subject");
        return new CvpEventBusSubject(String.join(".", segments), segments);
    }

    /**
     * Composes a final {@link CvpEventBusSubject} from a {@link CvpEventBusSubjectPrefix}
     * followed by zero or more {@link CvpEventBusSubject} segments.
     *
     * <p>Example:
     * <pre>{@code
     * CvpEventBusSubject finalSubject = CvpEventBusSubjects.buildFrom(
     *         OrderPrefix.ORDERS,
     *         CvpEventBusSubjects.from("v1"),
     *         CvpEventBusSubjects.from("created")
     * );
     * // canonicalName() -> "cvp.orders.v1.created"
     * }</pre>
     *
     * @param prefix domain prefix implementing {@link CvpEventBusSubjectPrefix}
     * @param parts  optional additional subject components appended in order
     * @return immutable composed {@link CvpEventBusSubject}
     * @throws NullPointerException     if {@code prefix}, {@code prefix.prefix()}, {@code parts}, or any part is {@code null}
     * @throws IllegalArgumentException if the prefix or any part contains invalid tokens
     */
    public static CvpEventBusSubject buildFrom(CvpEventBusSubjectPrefix prefix, CvpEventBusSubject... parts) {
        Objects.requireNonNull(prefix, "prefix must not be null");
        Objects.requireNonNull(parts, "parts must not be null");

        List<String> combined = new ArrayList<>(parseAndValidateSegments(prefix.prefix(), "prefix"));
        for (int i = 0; i < parts.length; i++) {
            CvpEventBusSubject part = Objects.requireNonNull(parts[i], "parts[" + i + "] must not be null");
            combined.addAll(part.segments());
        }
        validateWildcardPlacement(combined, String.join(".", combined));
        return new CvpEventBusSubject(String.join(".", combined), combined);
    }

    /**
     * Builds the partitioned subject for a given zero-based partition index following
     * the canonical convention {@code <original_subject>.partition.<index_of_partition>}.
     *
     * @param baseSubject    original unpartitioned subject (must not contain wildcards)
     * @param partitionIndex zero-based partition index ({@code >= 0})
     * @return partitioned {@link CvpEventBusSubject}
     * @throws IllegalArgumentException if {@code partitionIndex < 0} or {@code baseSubject} contains wildcards
     */
    public static CvpEventBusSubject partitionOf(CvpEventBusSubject baseSubject, int partitionIndex) {
        Objects.requireNonNull(baseSubject, "baseSubject must not be null");
        if (partitionIndex < 0) {
            throw new IllegalArgumentException("partitionIndex must be >= 0, got " + partitionIndex);
        }
        ensureConcrete(baseSubject, "baseSubject");
        List<String> segments = new ArrayList<>(baseSubject.segments().size() + 2);
        segments.addAll(baseSubject.segments());
        segments.add(PARTITION_SEGMENT);
        segments.add(Integer.toString(partitionIndex));
        return new CvpEventBusSubject(String.join(".", segments), segments);
    }

    /**
     * Resolves the list of concrete subjects for a handler given its configured {@code numberOfPartitions}.
     *
     * <ul>
     *   <li>If {@code numberOfPartitions == 1}, returns a singleton list containing {@code baseSubject} unchanged.</li>
     *   <li>If {@code numberOfPartitions > 1}, returns {@code numberOfPartitions} subjects formatted as
     *       {@code <baseSubject>.partition.0} through {@code <baseSubject>.partition.<numberOfPartitions - 1>}.</li>
     * </ul>
     *
     * @param baseSubject        original logical subject
     * @param numberOfPartitions positive partition count ({@code >= 1})
     * @return immutable list of resolved subjects
     */
    public static List<CvpEventBusSubject> resolvePartitionedSubjects(
            CvpEventBusSubject baseSubject,
            int numberOfPartitions
    ) {
        Objects.requireNonNull(baseSubject, "baseSubject must not be null");
        if (numberOfPartitions < 1) {
            throw new IllegalArgumentException("numberOfPartitions must be >= 1, got " + numberOfPartitions);
        }
        if (numberOfPartitions == 1) {
            return List.of(baseSubject);
        }
        List<CvpEventBusSubject> result = new ArrayList<>(numberOfPartitions);
        for (int i = 0; i < numberOfPartitions; i++) {
            result.add(partitionOf(baseSubject, i));
        }
        return List.copyOf(result);
    }

    /**
     * Computes the deterministic partition index for a routing key and returns the
     * corresponding {@code <baseSubject>.partition.<index>} subject.
     *
     * @param baseSubject     base logical subject
     * @param partitionKey    non-blank business key (e.g. {@code orderId} or {@code customerId})
     * @param totalPartitions total number of partitions ({@code >= 1})
     * @return resolved subject (unchanged if {@code totalPartitions == 1}, otherwise suffixed with {@code .partition.<index>})
     */
    public static CvpEventBusSubject resolvePartitionForKey(
            CvpEventBusSubject baseSubject,
            String partitionKey,
            int totalPartitions
    ) {
        Objects.requireNonNull(baseSubject, "baseSubject must not be null");
        Objects.requireNonNull(partitionKey, "partitionKey must not be null");
        if (partitionKey.isBlank()) {
            throw new IllegalArgumentException("partitionKey must not be blank");
        }
        if (totalPartitions < 1) {
            throw new IllegalArgumentException("totalPartitions must be >= 1, got " + totalPartitions);
        }
        if (totalPartitions == 1) {
            return baseSubject;
        }
        int partitionIndex = Math.floorMod(partitionKey.hashCode(), totalPartitions);
        return partitionOf(baseSubject, partitionIndex);
    }

    /**
     * Derives the convention-based Dead-Letter Queue subject formatted as {@code <baseSubject>.dlq}.
     *
     * <p>If {@code baseSubject} ends with a wildcard token ({@code *} or {@code >}), wildcard tokens
     * are replaced with {@code wildcard} before appending {@code .dlq} so the DLQ destination is always
     * a concrete publishable subject.
     *
     * @param baseSubject original consumer subject
     * @return concrete publishable DLQ {@link CvpEventBusSubject}
     */
    public static CvpEventBusSubject dlqOf(CvpEventBusSubject baseSubject) {
        Objects.requireNonNull(baseSubject, "baseSubject must not be null");
        List<String> segments = new ArrayList<>(baseSubject.segments().size() + 1);
        for (String seg : baseSubject.segments()) {
            if ("*".equals(seg) || ">".equals(seg)) {
                segments.add("wildcard");
            } else {
                segments.add(seg);
            }
        }
        segments.add(DLQ_SEGMENT);
        return new CvpEventBusSubject(String.join(".", segments), segments);
    }

    private static List<String> parseAndValidateSegments(String raw, String label) {
        Objects.requireNonNull(raw, label + " must not be null");
        String trimmed = raw.trim();
        if (trimmed.isEmpty()) {
            throw new IllegalArgumentException(label + " must not be blank");
        }
        String[] split = trimmed.split("\\.", -1);
        List<String> segments = new ArrayList<>(split.length);
        for (String token : split) {
            String clean = token.trim();
            if (clean.isEmpty()) {
                throw new IllegalArgumentException(
                        "Invalid " + label + " '" + raw + "': contains empty dot-delimited segment");
            }
            if (!VALID_SEGMENT.matcher(clean).matches()) {
                throw new IllegalArgumentException(
                        "Invalid token '" + clean + "' in " + label + " '" + raw + "'");
            }
            segments.add(clean);
        }
        validateWildcardPlacement(segments, trimmed);
        return segments;
    }

    private static void validateWildcardPlacement(List<String> segments, String display) {
        for (int i = 0; i < segments.size(); i++) {
            if (">".equals(segments.get(i)) && i != segments.size() - 1) {
                throw new IllegalArgumentException(
                        "Multi-token wildcard '>' must be the final segment in subject '" + display + "'");
            }
        }
    }

    private static void ensureConcrete(CvpEventBusSubject subject, String label) {
        for (String seg : subject.segments()) {
            if ("*".equals(seg) || ">".equals(seg)) {
                throw new IllegalArgumentException(
                        label + " must be a concrete subject without wildcards, got '" + subject.canonicalName() + "'");
            }
        }
    }
}
