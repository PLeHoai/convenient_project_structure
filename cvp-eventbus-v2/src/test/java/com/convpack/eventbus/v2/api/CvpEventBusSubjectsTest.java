package com.convpack.eventbus.v2.api;

import org.junit.jupiter.api.Test;

import java.lang.reflect.Modifier;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CvpEventBusSubjectsTest {

    enum OrderPrefix implements CvpEventBusSubjectPrefix {
        ORDERS("cvp.orders"),
        BILLING("cvp.billing");

        private final String prefix;

        OrderPrefix(String prefix) {
            this.prefix = prefix;
        }

        @Override
        public String prefix() {
            return prefix;
        }
    }

    @Test
    void subjectHasNoPublicConstructors() {
        assertThat(CvpEventBusSubject.class.getConstructors()).isEmpty();
        assertThat(CvpEventBusSubject.class.getDeclaredConstructors())
                .allSatisfy(ctor -> assertThat(Modifier.isPublic(ctor.getModifiers())).isFalse());
    }

    @Test
    void buildFromPrefixAndPartsProducesCanonicalSubject() {
        CvpEventBusSubject subject = CvpEventBusSubjects.buildFrom(
                OrderPrefix.ORDERS,
                CvpEventBusSubjects.from("v1"),
                CvpEventBusSubjects.from("created")
        );

        assertThat(subject.canonicalName()).isEqualTo("cvp.orders.v1.created");
        assertThat(subject.segments()).containsExactly("cvp", "orders", "v1", "created");
        assertThat(subject).isEqualTo(CvpEventBusSubjects.from("cvp.orders.v1.created"));
    }

    @Test
    void resolvePartitionedSubjectsFollowsPartitionSuffixConvention() {
        CvpEventBusSubject base = CvpEventBusSubjects.buildFrom(
                OrderPrefix.ORDERS,
                CvpEventBusSubjects.from("created")
        );

        assertThat(CvpEventBusSubjects.resolvePartitionedSubjects(base, 1))
                .containsExactly(base);

        List<CvpEventBusSubject> partitioned = CvpEventBusSubjects.resolvePartitionedSubjects(base, 3);
        assertThat(partitioned)
                .extracting(CvpEventBusSubject::canonicalName)
                .containsExactly(
                        "cvp.orders.created.partition.0",
                        "cvp.orders.created.partition.1",
                        "cvp.orders.created.partition.2"
                );
    }

    @Test
    void resolvePartitionForKeyIsDeterministic() {
        CvpEventBusSubject base = CvpEventBusSubjects.from("cvp.orders.created");
        CvpEventBusSubject first = CvpEventBusSubjects.resolvePartitionForKey(base, "order-42", 4);
        CvpEventBusSubject second = CvpEventBusSubjects.resolvePartitionForKey(base, "order-42", 4);

        assertThat(first).isEqualTo(second);
        assertThat(first.canonicalName()).startsWith("cvp.orders.created.partition.");
    }

    @Test
    void dlqOfAppendsDlqAndSanitizesWildcards() {
        assertThat(CvpEventBusSubjects.dlqOf(CvpEventBusSubjects.from("cvp.orders.created")).canonicalName())
                .isEqualTo("cvp.orders.created.dlq");
        assertThat(CvpEventBusSubjects.dlqOf(CvpEventBusSubjects.from("cvp.orders.>")).canonicalName())
                .isEqualTo("cvp.orders.wildcard.dlq");
    }

    @Test
    void rejectsInvalidSubjectInputs() {
        assertThatThrownBy(() -> CvpEventBusSubjects.from("   "))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> CvpEventBusSubjects.from("cvp..orders"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> CvpEventBusSubjects.from("cvp.>.orders"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> CvpEventBusSubjects.partitionOf(CvpEventBusSubjects.from("cvp.orders.*"), 0))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
