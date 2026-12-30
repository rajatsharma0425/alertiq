package io.github.rajatsharma0425.alertiq.ingestion;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;

final class ThrottledLogger {

    private final Logger log;
    private final long intervalNanos;
    private final AtomicLong lastLoggedAt;
    private final AtomicLong suppressed = new AtomicLong();

    ThrottledLogger(Logger log, Duration interval) {
        this.log = log;
        this.intervalNanos = interval.toNanos();
        this.lastLoggedAt = new AtomicLong(System.nanoTime() - intervalNanos);
    }

    void warn(String message, Throwable cause) {
        long now = System.nanoTime();
        long last = lastLoggedAt.get();
        if (now - last >= intervalNanos && lastLoggedAt.compareAndSet(last, now)) {
            long skipped = suppressed.getAndSet(0);
            log.warn("{} ({} similar warnings suppressed)", message, skipped, cause);
        } else {
            suppressed.incrementAndGet();
        }
    }
}