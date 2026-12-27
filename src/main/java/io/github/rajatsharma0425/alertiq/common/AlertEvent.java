package io.github.rajatsharma0425.alertiq.common;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

public record AlertEvent(
        UUID alertId,
        String source,
        String fingerprint,
        String alertName,
        String severity,
        String message,
        Map<String, String> labels,
        Instant occurredAt) {
}
