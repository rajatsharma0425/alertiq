package io.github.rajatsharma0425.alertiq.ingestion;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.web.servlet.MockMvc;

import io.github.rajatsharma0425.alertiq.TestcontainersConfiguration;

@SpringBootTest(properties = {
        "alertiq.ingestion.rate-limit.capacity=3",
        "alertiq.ingestion.rate-limit.refill-per-second=1"
})
@AutoConfigureMockMvc
@Import(TestcontainersConfiguration.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class RateLimitIntegrationTest {

    @TestConfiguration
    static class ClockOverride {
        @Bean
        @Primary
        MutableClock mutableClock() {
            return new MutableClock(Instant.now());
        }
    }

    @Autowired
    MockMvc mockMvc;

    @Autowired
    StringRedisTemplate redis;

    @Autowired
    MutableClock clock;

    @Autowired
    RateLimiter rateLimiter;

    @BeforeEach
    void resetClock() {
        clock.set(Instant.now());
    }

    private int sendAlert(String source) throws Exception {
        return mockMvc.perform(post("/api/v1/alerts")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("X-Source", source)
                        .content("""
                                {
                                "alertName": "DbConnectionTimeout",
                                "severity": "CRITICAL",
                                "labels": { "env": "prod" },
                                "occurredAt": "%s"
                                }
                                """.formatted(Instant.now())))
                .andReturn().getResponse().getStatus();
    }

    private void drain(String source, int tokens) {
        for (int i = 0; i < tokens; i++) {
            assertThat(rateLimiter.tryAcquire(source).allowed()).isTrue();
        }
    }

    @Test
    void fourthQuickRequestFrom_oneSourceGets429() throws Exception {
        String source = "src-" + UUID.randomUUID();

        assertThat(sendAlert(source)).isEqualTo(202);
        assertThat(sendAlert(source)).isEqualTo(202);
        assertThat(sendAlert(source)).isEqualTo(202);

        mockMvc.perform(post("/api/v1/alerts")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("X-Source", source)
                        .content("{}"))
                .andExpect(status().isTooManyRequests())
                .andExpect(header().exists(HttpHeaders.RETRY_AFTER))
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON));
    }

    @Test
    void anotherSourceIsNotAffectedByAnExhaustedBucket() throws Exception {
        String noisy = "noisy-" + UUID.randomUUID();
        String quiet = "quiet-" + UUID.randomUUID();

        for (int i = 0; i < 3; i++) {
            sendAlert(noisy);
        }
        assertThat(sendAlert(noisy)).isEqualTo(429);

        assertThat(sendAlert(quiet)).isEqualTo(202);
    }

    @Test
    void bucketKeyHasAnExpiry() throws Exception {
        String source = "ttl-" + UUID.randomUUID();
        sendAlert(source);

        Long ttlMs = redis.getExpire("ratelimit:" + source, java.util.concurrent.TimeUnit.MILLISECONDS);

        // ceil(3 * 1000 / 1) + 1000 = 4000 ms at most
        assertThat(ttlMs).isBetween(1L, 4000L);
    }

    @Test
    void refillsOneTokenPerSecond() {
        String source = "refill-" + UUID.randomUUID();
        drain(source, 3);
        assertThat(rateLimiter.tryAcquire(source).allowed()).isFalse();

        clock.advance(Duration.ofSeconds(1));

        assertThat(rateLimiter.tryAcquire(source).allowed()).isTrue();
        assertThat(rateLimiter.tryAcquire(source).allowed()).isFalse();
    }

    @Test
    void refillIsCappedAtCapacity() {
        String source = "cap-" + UUID.randomUUID();
        drain(source, 3);

        clock.advance(Duration.ofHours(1));   // would be 3,600 tokens uncapped

        int allowed = 0;
        for (int i = 0; i < 10; i++) {
            if (rateLimiter.tryAcquire(source).allowed()) {
                allowed++;
            }
        }
        assertThat(allowed).isEqualTo(3);
    }

    @Test
    void retryAfterIsTheExactTimeUntilTheNextToken() {
        String source = "retry-" + UUID.randomUUID();
        drain(source, 3);

        clock.advance(Duration.ofMillis(400));   // 0.4 tokens back, 0.6 still needed

        RateLimitDecision decision = rateLimiter.tryAcquire(source);
        assertThat(decision.allowed()).isFalse();
        assertThat(decision.retryAfter()).isEqualTo(Duration.ofMillis(600));
    }

    @Test
    void aClockThatMovesBackwardsNeitherRemovesNorAddsTokens() {
        String source = "skew-" + UUID.randomUUID();
        drain(source, 2);                          // 1 token left, bucket time = T

        clock.advance(Duration.ofSeconds(-5));     // clock jumps back to T - 5 s

        // Clamp 1: elapsed time is treated as 0, so the 1 remaining token is still there
        assertThat(rateLimiter.tryAcquire(source).allowed()).isTrue();
        assertThat(rateLimiter.tryAcquire(source).allowed()).isFalse();

        clock.advance(Duration.ofSeconds(6));      // back to T + 1 s

        // Clamp 2: the bucket time stayed at T, so exactly 1 s has passed, not 6 s
        assertThat(rateLimiter.tryAcquire(source).allowed()).isTrue();
        assertThat(rateLimiter.tryAcquire(source).allowed()).isFalse();
    }
}