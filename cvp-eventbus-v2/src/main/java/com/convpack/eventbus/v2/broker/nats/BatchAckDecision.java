package com.convpack.eventbus.v2.broker.nats;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Pure, broker-independent evaluator translating a handler's batch return value
 * and broker delivery counts into explicit {@code ACK}, {@code NAK}, and {@code DLQ} partitions.
 *
 * <p><strong>Rules:</strong>
 * <ul>
 *   <li>{@code ackedEventIds == null} → ACK all pending items.</li>
 *   <li>{@code ackedEventIds} is empty → NAK or DLQ all pending items (strict-order whole-batch retry).</li>
 *   <li>{@code ackedEventIds} is a non-empty subset → ACK items whose {@code eventId} is in the set;
 *       for all omitted items, NAK when {@code deliveredCount < maxDeliver}, or route to DLQ + TERM
 *       when {@code deliveredCount >= maxDeliver}.</li>
 * </ul>
 *
 * @param toAck items finalized as acknowledged by the handler
 * @param toNak items omitted by the handler with remaining delivery attempts ({@code deliveredCount < maxDeliver})
 * @param toDlq items omitted by the handler that have reached or exceeded {@code maxDeliver}
 * @param <T>   envelope item type
 */
public record BatchAckDecision<T>(
        List<T> toAck,
        List<T> toNak,
        List<T> toDlq
) {

    public BatchAckDecision {
        toAck = List.copyOf(Objects.requireNonNull(toAck, "toAck must not be null"));
        toNak = List.copyOf(Objects.requireNonNull(toNak, "toNak must not be null"));
        toDlq = List.copyOf(Objects.requireNonNull(toDlq, "toDlq must not be null"));
    }

    /**
     * Minimal metadata view required to evaluate an item's ack/nak/dlq outcome.
     */
    public interface DeliveryItem {
        String eventId();

        long deliveredCount();
    }

    /**
     * Evaluates the user-finalized batch decision against the broker's {@code maxDeliver} limit.
     *
     * @param pendingItems  ordered list of items passed to {@code handle} / {@code handleRaw}
     * @param ackedEventIds set of event IDs returned by the handler, or {@code null} meaning ACK ALL
     * @param maxDeliver    maximum allowed broker delivery attempts (e.g. {@code 3})
     * @param <T>           item type implementing {@link DeliveryItem}
     * @return immutable {@link BatchAckDecision}
     */
    public static <T extends DeliveryItem> BatchAckDecision<T> evaluate(
            List<T> pendingItems,
            Set<String> ackedEventIds,
            int maxDeliver
    ) {
        Objects.requireNonNull(pendingItems, "pendingItems must not be null");
        if (maxDeliver < 1) {
            throw new IllegalArgumentException("maxDeliver must be >= 1, got " + maxDeliver);
        }
        if (ackedEventIds == null) {
            return new BatchAckDecision<>(pendingItems, List.of(), List.of());
        }

        List<T> toAck = new ArrayList<>();
        List<T> toNak = new ArrayList<>();
        List<T> toDlq = new ArrayList<>();

        for (T item : pendingItems) {
            if (ackedEventIds.contains(item.eventId())) {
                toAck.add(item);
            } else if (item.deliveredCount() >= maxDeliver) {
                toDlq.add(item);
            } else {
                toNak.add(item);
            }
        }
        return new BatchAckDecision<>(toAck, toNak, toDlq);
    }
}
