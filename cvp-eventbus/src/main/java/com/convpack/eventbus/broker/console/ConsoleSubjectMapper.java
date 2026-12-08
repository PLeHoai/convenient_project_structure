package com.convpack.eventbus.broker.console;

import com.convpack.eventbus.api.CvpEventBusSubject;

import java.util.Objects;

/**
 * Translates logical {@link CvpEventBusSubject} instances into normalized Console channel names.
 */
public final class ConsoleSubjectMapper {

    private ConsoleSubjectMapper() {
    }

    /**
     * Converts a {@link CvpEventBusSubject} into a normalized lowercase console channel identifier.
     *
     * @param subject logical event bus subject
     * @return console channel string
     */
    public static String toConsoleChannel(CvpEventBusSubject subject) {
        Objects.requireNonNull(subject, "subject must not be null");
        return String.join(".", subject.segments().stream().map(String::trim).toList());
    }
}
