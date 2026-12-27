package io.github.rajatsharma0425.alertiq.common;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

//Message on alerts.raw. Plain data shared by ingestion and correlation.
public record AlertEvent(
        UUID alertId,
        String source,
        String fingerprint,
        String alertName,
        String severity,
        String message,
        Map<String, String> labels,
        Instant occurredAt,
        Instant receivedAt) {
}
