package io.github.rajatsharma0425.alertiq.ingestion;

import io.github.rajatsharma0425.alertiq.common.AlertEvent;
import io.github.rajatsharma0425.alertiq.common.BadRequestException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import org.springframework.stereotype.Component;


@Component
class AlertEventFactory {

    private static final Duration MAX_FUTURE = Duration.ofMinutes(1);
    private static final Duration MAX_PAST = Duration.ofHours(24);
    private static final int MAX_MESSAGE_LENGTH = 1_000;
    private static final String TRUNCATION_MARKER = "…[truncated]";

    private final Clock clock;
    
    AlertEventFactory(Clock clock){
        this.clock = clock;
    }

    public AlertEvent create(AlertRequest request, String source) {
        Instant receivedAt = clock.instant();
        checkOccurredAt(request.occurredAt(), receivedAt);
        checkLabels(request.labels());

        
        String alertName = request.alertName().trim();
        String severity = request.severity().toUpperCase(Locale.ROOT);

        Map<String, String> labels = new HashMap<>(request.labels());
        String env = labels.get("env").trim().toLowerCase(Locale.ROOT);
        labels.put("env", env);

        String fingerprint = fingerprint(source, alertName, env);

        return new AlertEvent(
            UUID.randomUUID(),
            source,
            fingerprint,
            alertName,
            severity,
            truncateMessage(request.message()),
            Map.copyOf(labels),
            request.occurredAt(),
            receivedAt);
        
    }

    private void checkOccurredAt(Instant occurredAt, Instant now){
        if(occurredAt.isAfter(now.plus(MAX_FUTURE))){
            throw new BadRequestException("occurredAt must be at most 1 minute in the future");
        }
        if (occurredAt.isBefore(now.minus(MAX_PAST))) {
            throw new BadRequestException("occurredAt must be at most 24 hours in the past");
        }

    }

    private void checkLabels(Map<String, String> labels) {
        String env = labels.get("env");
        if (env == null || env.isBlank()) {
            throw new BadRequestException("labels.env is required");
        }
    }

    private String truncateMessage(String message) {
        if (message == null || message.length() <= MAX_MESSAGE_LENGTH) {
            return message;
        }
        return message.substring(0, MAX_MESSAGE_LENGTH - TRUNCATION_MARKER.length())
                + TRUNCATION_MARKER;
    }

    private static String fingerprint(String source, String alertName, String env){
        String input = lengthPrefixed(source) + lengthPrefixed(alertName) + lengthPrefixed(env);
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(input.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is not available", e);
        }
    }

    private static String lengthPrefixed(String value) {
        return value.length() + ":" + value;
        
    }
}
    



