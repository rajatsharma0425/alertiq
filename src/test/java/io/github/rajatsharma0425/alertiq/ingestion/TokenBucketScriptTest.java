package io.github.rajatsharma0425.alertiq.ingestion;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

@Testcontainers
class TokenBucketScriptTest {

    private static final long T = 1_800_000_000_000L;   // an arbitrary "now" in milliseconds

    @SuppressWarnings("resource")
    @Container
    static GenericContainer<?> redisContainer =
            new GenericContainer<>(DockerImageName.parse("redis:8")).withExposedPorts(6379);

    static LettuceConnectionFactory connectionFactory;
    static StringRedisTemplate redis;
    static DefaultRedisScript<List> script;

    @BeforeAll
    static void setUp() {
        connectionFactory = new LettuceConnectionFactory(
                redisContainer.getHost(), redisContainer.getMappedPort(6379));
        connectionFactory.afterPropertiesSet();
        redis = new StringRedisTemplate(connectionFactory);
        redis.afterPropertiesSet();
        script = new DefaultRedisScript<>();
        script.setLocation(new ClassPathResource("scripts/token-bucket.lua"));
        script.setResultType(List.class);
    }

    @AfterAll
    static void tearDown() {
        connectionFactory.destroy();
    }

    private record Decision(boolean allowed, long retryAfterMs) {
    }

    private Decision acquire(String key, long capacity, long refillPerSecond, long nowMs) {
        List<?> result = redis.execute(script, List.of(key),
                String.valueOf(capacity), String.valueOf(refillPerSecond), String.valueOf(nowMs));
        return new Decision(((Long) result.get(0)) == 1L, (Long) result.get(1));
    }

    private String newKey() {
        return "ratelimit:" + UUID.randomUUID();
    }

    @Test
    void allowsABurstUpToCapacityThenDenies() {
        String key = newKey();

        for (int i = 0; i < 3; i++) {
            assertThat(acquire(key, 3, 1, T).allowed()).isTrue();
        }
        Decision denied = acquire(key, 3, 1, T);

        assertThat(denied.allowed()).isFalse();
        assertThat(denied.retryAfterMs()).isEqualTo(1000);
    }

    @Test
    void refillsOverTime() {
        String key = newKey();
        for (int i = 0; i < 3; i++) {
            acquire(key, 3, 1, T);
        }

        Decision halfASecondLater = acquire(key, 3, 1, T + 500);
        Decision aSecondLater = acquire(key, 3, 1, T + 1000);

        assertThat(halfASecondLater.allowed()).isFalse();
        assertThat(halfASecondLater.retryAfterMs()).isEqualTo(500);
        assertThat(aSecondLater.allowed()).isTrue();
        assertThat(acquire(key, 3, 1, T + 1000).allowed()).isFalse();
    }

    @Test
    void neverRefillsBeyondCapacity() {
        String key = newKey();
        for (int i = 0; i < 3; i++) {
            acquire(key, 3, 1, T);
        }

        long muchLater = T + 60_000;
        for (int i = 0; i < 3; i++) {
            assertThat(acquire(key, 3, 1, muchLater).allowed()).isTrue();
        }
        assertThat(acquire(key, 3, 1, muchLater).allowed()).isFalse();
    }

    @Test
    void sourcesAreIndependent() {
        String a = newKey();
        String b = newKey();
        for (int i = 0; i < 3; i++) {
            acquire(a, 3, 1, T);
        }

        assertThat(acquire(a, 3, 1, T).allowed()).isFalse();
        assertThat(acquire(b, 3, 1, T).allowed()).isTrue();
    }

    @Test
    void aClockThatIsBehindRefillsNothingAndDoesNotRewindTime() {
        String key = newKey();
        for (int i = 0; i < 3; i++) {
            acquire(key, 3, 1, T);
        }

        Decision fiveSecondsBehind = acquire(key, 3, 1, T - 5000);
        Decision correctClockOneSecondLater = acquire(key, 3, 1, T + 1000);

        assertThat(fiveSecondsBehind.allowed()).isFalse();
        assertThat(correctClockOneSecondLater.allowed()).isTrue();
        // only one token has accumulated since T; had the timestamp been rewound, more would have
        assertThat(acquire(key, 3, 1, T + 1000).allowed()).isFalse();
    }

    @Test
    void anExpiredBucketBehavesLikeAFullOne() {
        String key = newKey();
        for (int i = 0; i < 3; i++) {
            acquire(key, 3, 1, T);
        }
        assertThat(acquire(key, 3, 1, T).allowed()).isFalse();

        redis.delete(key);   // what the expiry does

        for (int i = 0; i < 3; i++) {
            assertThat(acquire(key, 3, 1, T).allowed()).isTrue();
        }
    }

    @Test
    void bucketKeyExpiresAfterTheFullRefillTimePlusMargin() {
        String key = newKey();

        acquire(key, 600, 300, T);   // refill-from-empty time is 2 s, plus 1 s margin = 3 s

        Long ttlMs = redis.getExpire(key, TimeUnit.MILLISECONDS);
        assertThat(ttlMs).isBetween(2500L, 3000L);
    }
}