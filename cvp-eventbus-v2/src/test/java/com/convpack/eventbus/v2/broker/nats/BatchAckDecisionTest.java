package com.convpack.eventbus.v2.broker.nats;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class BatchAckDecisionTest {

    private record StubItem(String eventId, long deliveredCount) implements BatchAckDecision.DeliveryItem {
    }

    @Test
    void returningNullAcksEntireBatch() {
        List<StubItem> batch = List.of(
                new StubItem("e1", 1),
                new StubItem("e2", 3)
        );

        BatchAckDecision<StubItem> decision = BatchAckDecision.evaluate(batch, null, 3);

        assertThat(decision.toAck()).containsExactlyElementsOf(batch);
        assertThat(decision.toNak()).isEmpty();
        assertThat(decision.toDlq()).isEmpty();
    }

    @Test
    void returningEmptyListNaksWholeBatchUntilMaxDeliverThenRoutesToDlq() {
        List<StubItem> attempt1 = List.of(new StubItem("e1", 1), new StubItem("e2", 1));
        BatchAckDecision<StubItem> d1 = BatchAckDecision.evaluate(attempt1, Set.of(), 3);
        assertThat(d1.toAck()).isEmpty();
        assertThat(d1.toNak()).extracting(StubItem::eventId).containsExactly("e1", "e2");
        assertThat(d1.toDlq()).isEmpty();

        List<StubItem> attempt2 = List.of(new StubItem("e1", 2), new StubItem("e2", 2));
        BatchAckDecision<StubItem> d2 = BatchAckDecision.evaluate(attempt2, Set.of(), 3);
        assertThat(d2.toNak()).extracting(StubItem::eventId).containsExactly("e1", "e2");
        assertThat(d2.toDlq()).isEmpty();

        List<StubItem> attempt3 = List.of(new StubItem("e1", 3), new StubItem("e2", 3));
        BatchAckDecision<StubItem> d3 = BatchAckDecision.evaluate(attempt3, Set.of(), 3);
        assertThat(d3.toAck()).isEmpty();
        assertThat(d3.toNak()).isEmpty();
        assertThat(d3.toDlq()).extracting(StubItem::eventId).containsExactly("e1", "e2");
    }

    @Test
    void partialReturnAcksReturnedNaksUnderLimitAndDlqsAtLimit() {
        List<StubItem> batch = List.of(
                new StubItem("ok-1", 1),
                new StubItem("retry-2", 2),
                new StubItem("exhausted-3", 3)
        );

        BatchAckDecision<StubItem> decision = BatchAckDecision.evaluate(batch, Set.of("ok-1"), 3);

        assertThat(decision.toAck()).extracting(StubItem::eventId).containsExactly("ok-1");
        assertThat(decision.toNak()).extracting(StubItem::eventId).containsExactly("retry-2");
        assertThat(decision.toDlq()).extracting(StubItem::eventId).containsExactly("exhausted-3");
    }
}
