package io.github.rajatsharma0425.alertiq.ingestion;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

@Component
class RateLimiter {

    private static final Logger log = LoggerFactory.getLogger(RateLimiter.class);

    private static final DefaultRedisScript<List> TOKEN_BUCKET = new DefaultRedisScript<>();

    static {
        TOKEN_BUCKET.setLocation(new ClassPathResource("scripts/token-bucket.lua"));
        TOKEN_BUCKET.setResultType(List.class);
    }

    private final StringRedisTemplate redis;
    private final Clock clock;
    private final long capacity;
    private final long refillPerSecond;
    private final ThrottledLogger throttledLog = new ThrottledLogger(log, Duration.ofSeconds(30));

    RateLimiter(StringRedisTemplate redis,
                Clock clock,
                @Value("${alertiq.ingestion.rate-limit.capacity:600}") long capacity,
                @Value("${alertiq.ingestion.rate-limit.refill-per-second:300}") long refillPerSecond) {
        this.redis = redis;
        this.clock = clock;
        this.capacity = capacity;
        this.refillPerSecond = refillPerSecond;
    }

    RateLimitDecision tryAcquire(String source) {
        try {
            List<?> result = redis.execute(
                    TOKEN_BUCKET,
                    List.of("ratelimit:" + source),
                    String.valueOf(capacity),
                    String.valueOf(refillPerSecond),
                    String.valueOf(clock.millis()));
            boolean allowed = ((Long) result.get(0)) == 1L;
            if (allowed) {
                return RateLimitDecision.ALLOWED;
            }
            return RateLimitDecision.deniedFor(Duration.ofMillis((Long) result.get(1)));
        } catch (DataAccessException e) {
            throttledLog.warn("Redis unavailable, rate limiting skipped", e);
            return RateLimitDecision.ALLOWED;   // fail open: never lose an alert because Redis is down
        }
    }
}