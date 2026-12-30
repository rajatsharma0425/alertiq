package io.github.rajatsharma0425.alertiq.ingestion;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.rajatsharma0425.alertiq.common.AlertEvent;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class AlertDeduplicatorTest {

    private static final Instant OCCURRED_AT = Instant.parse("2026-12-10T16:40:12Z");

    private AlertEvent event(String source, String alertName, String message,
                             Map<String, String> labels, Instant occurredAt) {
        return new AlertEvent(
                UUID.randomUUID(),           // differs on every call, like a retry
                source,
                "fingerprint",
                alertName,
                "CRITICAL",
                message,
                labels,
                occurredAt,
                Instant.now());              // differs on every call, like a retry
    }

    private AlertEvent base() {
        return event("payments", "DbConnectionTimeout", "Timed out",
                Map.of("env", "prod", "host", "pay-1"), OCCURRED_AT);
    }

    @Test
    void sameAlertGivesSameKeyEvenWithDifferentAlertIdAndReceivedAt() {
        assertThat(AlertDeduplicator.dedupKey(base()))
                .isEqualTo(AlertDeduplicator.dedupKey(base()));
    }

    @Test
    void keyHasPrefixAndSha256HexSuffix() {
        assertThat(AlertDeduplicator.dedupKey(base())).matches("dedup:[0-9a-f]{64}");
    }

    @Test
    void differentHostGivesDifferentKey() {
        AlertEvent otherHost = event("payments", "DbConnectionTimeout", "Timed out",
                Map.of("env", "prod", "host", "pay-2"), OCCURRED_AT);

        assertThat(AlertDeduplicator.dedupKey(otherHost))
                .isNotEqualTo(AlertDeduplicator.dedupKey(base()));
    }

    @Test
    void differentOccurredAtGivesDifferentKey() {
        AlertEvent later = event("payments", "DbConnectionTimeout", "Timed out",
                Map.of("env", "prod", "host", "pay-1"), OCCURRED_AT.plusSeconds(1));

        assertThat(AlertDeduplicator.dedupKey(later))
                .isNotEqualTo(AlertDeduplicator.dedupKey(base()));
    }

    @Test
    void differentMessageGivesDifferentKey() {
        AlertEvent other = event("payments", "DbConnectionTimeout", "Another message",
                Map.of("env", "prod", "host", "pay-1"), OCCURRED_AT);

        assertThat(AlertDeduplicator.dedupKey(other))
                .isNotEqualTo(AlertDeduplicator.dedupKey(base()));
    }

    @Test
    void differentSourceGivesDifferentKey() {
        AlertEvent other = event("billing", "DbConnectionTimeout", "Timed out",
                Map.of("env", "prod", "host", "pay-1"), OCCURRED_AT);

        assertThat(AlertDeduplicator.dedupKey(other))
                .isNotEqualTo(AlertDeduplicator.dedupKey(base()));
    }

    @Test
    void labelOrderDoesNotMatter() {
        Map<String, String> envFirst = new LinkedHashMap<>();
        envFirst.put("env", "prod");
        envFirst.put("host", "pay-1");
        Map<String, String> hostFirst = new LinkedHashMap<>();
        hostFirst.put("host", "pay-1");
        hostFirst.put("env", "prod");

        AlertEvent a = event("payments", "DbConnectionTimeout", "Timed out", envFirst, OCCURRED_AT);
        AlertEvent b = event("payments", "DbConnectionTimeout", "Timed out", hostFirst, OCCURRED_AT);

        assertThat(AlertDeduplicator.dedupKey(a)).isEqualTo(AlertDeduplicator.dedupKey(b));
    }

    @Test
    void shiftingTheBoundaryBetweenSourceAndAlertNameGivesDifferentKey() {
        Map<String, String> labels = Map.of("env", "prod");
        AlertEvent a = event("ab", "c", "m", labels, OCCURRED_AT);
        AlertEvent b = event("a", "bc", "m", labels, OCCURRED_AT);

        assertThat(AlertDeduplicator.dedupKey(a)).isNotEqualTo(AlertDeduplicator.dedupKey(b));
    }

    @Test
    void nullMessageAndEmptyMessageGiveDifferentKeys() {
        Map<String, String> labels = Map.of("env", "prod");
        AlertEvent withNull = event("payments", "DbConnectionTimeout", null, labels, OCCURRED_AT);
        AlertEvent withEmpty = event("payments", "DbConnectionTimeout", "", labels, OCCURRED_AT);

        assertThat(AlertDeduplicator.dedupKey(withNull))
                .isNotEqualTo(AlertDeduplicator.dedupKey(withEmpty));
    }
}