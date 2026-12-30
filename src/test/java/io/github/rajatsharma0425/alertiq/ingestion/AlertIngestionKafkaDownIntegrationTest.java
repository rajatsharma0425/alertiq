package io.github.rajatsharma0425.alertiq.ingestion;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import io.github.rajatsharma0425.alertiq.TestcontainersConfiguration;
import java.time.Duration;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.MediaType;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.kafka.KafkaContainer;

@Import(TestcontainersConfiguration.class)
// application.yml already sets max.block.ms=2000. The property is repeated here so this class's
// configuration differs from the other @SpringBootTest classes: Spring then builds its own context
// (and its own Kafka container) instead of reusing one that this test is about to stop.
@SpringBootTest(properties = "spring.kafka.producer.properties.max.block.ms=2000") 
@AutoConfigureMockMvc
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class AlertIngestionKafkaDownIntegrationTest {

    @Autowired
    MockMvc mockMvc;

    @Autowired
    KafkaContainer kafka;

    @Autowired
    StringRedisTemplate redis;

    @Test
    void returns503QuicklyWhenKafkaIsDown() throws Exception {
        kafka.stop();

        String body = """
                {
                  "alertName": "DbConnectionTimeout",
                  "severity": "CRITICAL",
                  "labels": { "env": "prod" },
                  "occurredAt": "%s"
                }
                """.formatted(Instant.now());

        long start = System.nanoTime();

        mockMvc.perform(post("/api/v1/alerts")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("X-Source", "payment-service")
                        .content(body))
                .andExpect(status().isServiceUnavailable())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.detail").value("Alert could not be accepted right now, please retry"));

        assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(10));
        assertThat(redis.keys("dedup:*")).isEmpty();
    }
}