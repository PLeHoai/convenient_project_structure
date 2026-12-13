package com.convpack.eventbus.v2.api;

/**
 * Contract for organizing business-domain subject prefixes (e.g. via domain enums or constants).
 *
 * <p>Example:
 * <pre>{@code
 * public enum OrderSubjectPrefix implements CvpEventBusSubjectPrefix {
 *     ORDERS("cvp.orders"),
 *     PAYMENTS("cvp.payments");
 *
 *     private final String prefix;
 *
 *     OrderSubjectPrefix(String prefix) { this.prefix = prefix; }
 *
 *     @Override
 *     public String prefix() { return prefix; }
 * }
 *
 * CvpEventBusSubject orderCreated = CvpEventBusSubjects.buildFrom(
 *         OrderSubjectPrefix.ORDERS,
 *         CvpEventBusSubjects.from("created")
 * );
 * }</pre>
 */
@FunctionalInterface
public interface CvpEventBusSubjectPrefix {

    /**
     * Returns the non-blank dot-delimited domain prefix (e.g. {@code "cvp.orders"}).
     *
     * @return canonical subject prefix
     */
    String prefix();
}
