package io.github.rajatsharma0425.alertiq.ingestion;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

import io.github.rajatsharma0425.alertiq.common.AlertEvent;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

@ExtendWith(MockitoExtension.class)
class AlertDeduplicatorRedisTest {

    @Mock
    StringRedisTemplate redis;

    @Mock
    ValueOperations<String, String> valueOps;

    AlertDeduplicator deduplicator;

    private final AlertEvent event = new AlertEvent(
            UUID.randomUUID(), "payments", "fingerprint", "DbConnectionTimeout", "CRITICAL",
            "Timed out", Map.of("env", "prod"), Instant.now(), Instant.now());

    @BeforeEach
    void setUp() {
        deduplicator = new AlertDeduplicator(redis, Duration.ofMinutes(5));
    }

    @Test
    void firstAlertWinsTheKeyAndIsTreatedAsNew() {
        when(redis.opsForValue()).thenReturn(valueOps);
        when(valueOps.setIfAbsent(anyString(), anyString(), any(Duration.class))).thenReturn(true);

        assertThat(deduplicator.claim(event)).isEmpty();
    }

    @Test
    void retryGetsTheAlertIdStoredByTheFirstRequest() {
        UUID stored = UUID.randomUUID();
        when(redis.opsForValue()).thenReturn(valueOps);
        when(valueOps.setIfAbsent(anyString(), anyString(), any(Duration.class))).thenReturn(false);
        when(valueOps.get(anyString())).thenReturn(stored.toString());

        assertThat(deduplicator.claim(event)).contains(stored);
    }

    @Test
    void keyExpiringBetweenSetAndGetIsTreatedAsNew() {
        when(redis.opsForValue()).thenReturn(valueOps);
        when(valueOps.setIfAbsent(anyString(), anyString(), any(Duration.class))).thenReturn(false);
        when(valueOps.get(anyString())).thenReturn(null);

        assertThat(deduplicator.claim(event)).isEmpty();
    }

    @Test
    void claimFailsOpenWhenRedisIsDown() {
        when(redis.opsForValue()).thenReturn(valueOps);
        when(valueOps.setIfAbsent(anyString(), anyString(), any(Duration.class)))
                .thenThrow(new RedisConnectionFailureException("Redis is down"));

        assertThat(deduplicator.claim(event)).isEmpty();
    }

    @Test
    void releaseSwallowsRedisErrors() {
        when(redis.delete(anyString())).thenThrow(new RedisConnectionFailureException("Redis is down"));

        assertThatCode(() -> deduplicator.release(event)).doesNotThrowAnyException();
    }
}