package io.github.rajatsharma0425.alertiq.ingestion;

import java.time.Duration;

record RateLimitDecision(boolean allowed, Duration retryAfter) {

    static final RateLimitDecision ALLOWED = new RateLimitDecision(true, Duration.ZERO);

    static RateLimitDecision deniedFor(Duration retryAfter) {
        return new RateLimitDecision(false, retryAfter);
    }
}