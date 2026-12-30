package io.github.rajatsharma0425.alertiq.ingestion;

import java.time.Duration;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import io.github.rajatsharma0425.alertiq.common.AlertEvent;

@Component
class AlertDeduplicator {

    private static final Logger log = LoggerFactory.getLogger(AlertDeduplicator.class);
    private static final long LOG_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(30);

    private final AtomicLong lastWarnAt = new AtomicLong(System.nanoTime() - LOG_INTERVAL_NANOS);
    private final AtomicLong suppressed = new AtomicLong();

    private final StringRedisTemplate redis;
    private final Duration ttl;

    AlertDeduplicator(StringRedisTemplate redis,
                      @Value("${alertiq.ingestion.dedup-ttl:PT5M}") Duration ttl) {
        this.redis = redis;
        this.ttl = ttl;
    }

    /** Empty = new alert, go ahead and publish. Present = a retry; reply with this alertId. */
    Optional<UUID> claim(AlertEvent event) {
        String key = dedupKey(event);
        try {
            //SET NX
            Boolean claimed = redis.opsForValue().setIfAbsent(key, event.alertId().toString(), ttl);
            if (Boolean.TRUE.equals(claimed)) {
                return Optional.empty();
            }
            //GET
            String existing = redis.opsForValue().get(key);
            if (existing == null) {
                return Optional.empty();   // key expired between SET NX and GET: treat as new
            }
            return Optional.of(UUID.fromString(existing));
        } catch (DataAccessException e) {
            warnRedisUnavailable("skipping dedup", event.alertId(), e);
            return Optional.empty();       // fail open: never lose an alert because Redis is down
        }
    }
    //Deletes without checking the value still matches this alertId. If claim failed open, this could remove a key another request owns.
    //A compare-and-delete Lua script would close this gap.
    void release(AlertEvent event) {
        try {
            redis.delete(dedupKey(event));
        } catch (DataAccessException e) {
            warnRedisUnavailable("could not release dedup key", event.alertId(), e);
        }
    }

    static String dedupKey(AlertEvent event) {
        StringBuilder input = new StringBuilder();
        input.append(Hashing.lengthPrefixed(event.source()));
        input.append(Hashing.lengthPrefixed(event.alertName()));
        input.append(Hashing.lengthPrefixed(event.severity()));
        input.append(event.labels().size()).append(':');
        new TreeMap<>(event.labels()).forEach((k, v) -> input.append(Hashing.lengthPrefixed(k)).append(Hashing.lengthPrefixed(v)));
        input.append(Hashing.lengthPrefixed(event.message()));
        input.append(Hashing.lengthPrefixed(event.occurredAt().toString()));
        return "dedup:" + Hashing.sha256Hex(input.toString());
    }

    private void warnRedisUnavailable(String action, UUID alertId, DataAccessException e) {
        long now = System.nanoTime();
        long last = lastWarnAt.get();
        if (now - last >= LOG_INTERVAL_NANOS && lastWarnAt.compareAndSet(last, now)) {
            long skipped = suppressed.getAndSet(0);
            log.warn("Redis unavailable, {} (alertId={}; {} similar warnings suppressed)",
                    action, alertId, skipped, e);
        } else {
            suppressed.incrementAndGet();
        }
    }
}