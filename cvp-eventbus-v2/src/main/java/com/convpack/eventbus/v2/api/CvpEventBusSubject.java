package com.convpack.eventbus.v2.api;

import java.util.List;
import java.util.Objects;

/**
 * Immutable, validated wrapper representing a canonical {@code cvp-eventbus-v2} subject.
 *
 * <p>This class intentionally exposes <strong>no public constructor</strong>. All instances
 * must be created through {@link CvpEventBusSubjects} (either
 * {@link CvpEventBusSubjects#buildFrom(CvpEventBusSubjectPrefix, CvpEventBusSubject...)}
 * or {@link CvpEventBusSubjects#from(String)}), preventing unvalidated raw {@link String}
 * values from leaking into stream provisioning, consumer registration, or publishing APIs.
 *
 * <p>Thread-safe and immutable.
 */
public final class CvpEventBusSubject {

    private final String canonicalName;
    private final List<String> segments;

    /**
     * Package-private constructor accessible exclusively via {@link CvpEventBusSubjects}.
     *
     * @param canonicalName validated, trimmed, dot-delimited canonical subject name
     * @param segments      validated, unmodifiable list of subject tokens
     */
    CvpEventBusSubject(String canonicalName, List<String> segments) {
        this.canonicalName = Objects.requireNonNull(canonicalName, "canonicalName must not be null");
        this.segments = List.copyOf(Objects.requireNonNull(segments, "segments must not be null"));
    }

    /**
     * Returns the canonical dot-separated subject string (e.g. {@code "cvp.orders.created"}).
     *
     * @return non-blank canonical subject string
     */
    public String canonicalName() {
        return canonicalName;
    }

    /**
     * Returns an unmodifiable list of dot-delimited subject segments.
     *
     * @return unmodifiable non-empty segment list
     */
    public List<String> segments() {
        return segments;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof CvpEventBusSubject that)) {
            return false;
        }
        return canonicalName.equals(that.canonicalName);
    }

    @Override
    public int hashCode() {
        return canonicalName.hashCode();
    }

    @Override
    public String toString() {
        return canonicalName;
    }
}
