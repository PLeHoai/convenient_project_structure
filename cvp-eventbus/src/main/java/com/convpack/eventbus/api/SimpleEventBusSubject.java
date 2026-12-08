package com.convpack.eventbus.api;

import java.util.Objects;

/**
 * Immutable default implementation of {@link CvpEventBusSubject}.
 *
 * @param canonicalName non-blank canonical dot-separated subject name
 */
public record SimpleEventBusSubject(String canonicalName) implements CvpEventBusSubject {

    public SimpleEventBusSubject {
        Objects.requireNonNull(canonicalName, "canonicalName must not be null");
        canonicalName = canonicalName.trim();
        if (canonicalName.isEmpty()) {
            throw new IllegalArgumentException("canonicalName must not be blank");
        }
    }
}
