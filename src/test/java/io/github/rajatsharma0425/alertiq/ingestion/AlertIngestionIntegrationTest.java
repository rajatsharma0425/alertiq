package io.github.rajatsharma0425.alertiq.ingestion;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;

import com.jayway.jsonpath.DocumentContext;
import com.jayway.jsonpath.JsonPath;
import io.github.rajatsharma0425.alertiq.TestcontainersConfiguration;
import io.github.rajatsharma0425.alertiq.common.KafkaTopics;

import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.kafka.KafkaContainer;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
@AutoConfigureMockMvc
class AlertIngestionIntegrationTest {

    @Autowired
    MockMvc mockMvc;

    @Autowired
    KafkaContainer kafka;

    @Autowired
    KafkaAdmin kafkaAdmin;

    @Autowired
    StringRedisTemplate redis;

    private AlertsRawReader reader;

    @BeforeEach
    void setUp() {
        reader = new AlertsRawReader(kafka.getBootstrapServers());
    }
    
    @AfterEach
    void tearDown() {
        reader.close();
    }

    private String validAlertJson(Instant occurredAt){
        return """
            {"alertName": "DbConnectionTimeout",
                  "severity": "critical",
                  "message": "Timed out acquiring connection after 30s",
                  "labels": { "env": "Prod", "host": "pay-7f9c" },
                  "occurredAt": "%s"
        }
        """.formatted(occurredAt);
    }

    private String alertJson(String message, String host, Instant occurredAt) {
        return """
                {
                "alertName": "DbConnectionTimeout",
                "severity": "CRITICAL",
                "message": "%s",
                "labels": { "env": "prod", "host": "%s" },
                "occurredAt": "%s"
                }
                """.formatted(message, host, occurredAt);
    }

    private String postValidAlert(Instant occurredAt) throws Exception {
        String response = mockMvc.perform(post("/api/v1/alerts")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("X-Source", "payment-service")
                        .content(validAlertJson(occurredAt)))
                        .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.alertId").exists())
                .andReturn()
                .getResponse()
                .getContentAsString();
        
        return JsonPath.read(response, "$.alertId");

    }

    private String postAlert(String body) throws Exception {
        String response = mockMvc.perform(post("/api/v1/alerts")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("X-Source", "payment-service")
                        .content(body))
                .andExpect(status().isAccepted())
                .andReturn()
                .getResponse()
                .getContentAsString();
        return JsonPath.read(response, "$.alertId");
    }

    @Test
    void acceptsValidAlertAndReturns202WithAlertId() throws Exception {
        String alertId = postValidAlert(Instant.now());

        assertThat(UUID.fromString(alertId)).isNotNull();
    }

    @Test
    void publishesNormalisedEventToKafka() throws Exception {
        Instant occurredAt = Instant.now();

        String alertId = postValidAlert(occurredAt);

        ConsumerRecord<String, String> record = reader
                .await(r -> r.value().contains(alertId), Duration.ofSeconds(15))
                .orElseThrow(() -> new AssertionError("No message with alertId " + alertId));
        DocumentContext json = JsonPath.parse(record.value());
        assertThat(json.read("$.alertId", String.class)).isEqualTo(alertId);
        assertThat(record.key()).isEqualTo(json.read("$.fingerprint", String.class));
        assertThat(record.key()).matches("[0-9a-f]{64}");
        assertThat(json.read("$.source", String.class)).isEqualTo("payment-service");
        assertThat(json.read("$.alertName", String.class)).isEqualTo("DbConnectionTimeout");
        assertThat(json.read("$.severity", String.class)).isEqualTo("CRITICAL");
        assertThat(json.read("$.message", String.class)).isEqualTo("Timed out acquiring connection after 30s");
        assertThat(json.read("$.labels.env", String.class)).isEqualTo("prod");
        assertThat(json.read("$.labels.host", String.class)).isEqualTo("pay-7f9c");
        assertThat(Instant.parse(json.read("$.occurredAt", String.class))).isEqualTo(occurredAt);
        assertThat(Instant.parse(json.read("$.receivedAt", String.class))).isAfterOrEqualTo(occurredAt);
        assertThat(record.headers().lastHeader("__TypeId__")).isNull();
    }

    @Test
    void rejectsInvalidAlertWith400AndPublishesNothing() throws Exception {
        String marker = "invalid-" + UUID.randomUUID();
        String body = """
                {
                "alertName": "",
                "severity": "CRITICAL",
                "message": "%s",
                "labels": { "env": "prod" },
                "occurredAt": "%s"
                }
                """.formatted(marker, Instant.now());

        mockMvc.perform(post("/api/v1/alerts")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("X-Source", "payment-service")
                        .content(body))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.status").value(400));
        //Checks Kafka as well
        assertThat(reader.await(r -> r.value().contains(marker), Duration.ofSeconds(3))).isEmpty();
    }

    @Test
    void rejectsAlertWithoutEnvLabelWith400() throws Exception {
        String body = """
                {
                "alertName": "DbConnectionTimeout",
                "severity": "CRITICAL",
                "labels": { "region": "ap-south-1" },
                "occurredAt": "%s"
                }
                """.formatted(Instant.now());

        mockMvc.perform(post("/api/v1/alerts")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("X-Source", "payment-service")
                        .content(body))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.detail").value("labels.env is required"));
    }

    @Test
    void rejectsMalformedJsonWith400ProblemDetail() throws Exception {
        String body = """
                {
                "alertName": "DbConnectionTimeout",
                "severity": "CRITICAL",
                "labels": { "env": "prod" },
                "occurredAt": "%s"
                """.formatted(Instant.now());    // the closing brace is missing on purpose

        mockMvc.perform(post("/api/v1/alerts")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("X-Source", "payment-service")
                        .content(body))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.status").value(400))
                .andExpect(jsonPath("$.detail").isNotEmpty());
    }

    @Test
    void createsAlertsRawTopicWithConfiguredPartitionsAndReplicas() {
        TopicDescription topic = kafkaAdmin
                .describeTopics(KafkaTopics.ALERTS_RAW)
                .get(KafkaTopics.ALERTS_RAW);

        assertThat(topic.partitions()).hasSize(24);
        assertThat(topic.partitions().get(0).replicas()).hasSize(1);
    }

    @Test
    void retryOfTheSameAlertReturnsTheSameAlertIdAndPublishesOnce() throws Exception {
        String message = "retry-" + UUID.randomUUID();
        String body = alertJson(message, "pay-1", Instant.now());

        String first = postAlert(body);
        String second = postAlert(body);

        assertThat(second).isEqualTo(first);
        assertThat(reader.collect(r -> r.value().contains(message), Duration.ofSeconds(3))).hasSize(1);
    }

    @Test
    void tenHostsReportingTheSameOutageAreTenSeparateAlerts() throws Exception {
        String message = "outage-" + UUID.randomUUID();
        Instant occurredAt = Instant.now();

        Set<String> alertIds = new HashSet<>();
        for (int i = 1; i <= 10; i++) {
            alertIds.add(postAlert(alertJson(message, "pay-host-" + i, occurredAt)));
        }

        assertThat(alertIds).hasSize(10);
        List<ConsumerRecord<String, String>> records =
                reader.collect(r -> r.value().contains(message), Duration.ofSeconds(3));
        assertThat(records).hasSize(10);
        assertThat(records.stream().map(ConsumerRecord::key).distinct()).hasSize(1);
    }

    @Test
    void dedupKeysAreStoredWithAnExpiry() throws Exception {
        postAlert(alertJson("ttl-" + UUID.randomUUID(), "pay-1", Instant.now()));

        Set<String> keys = redis.keys("dedup:*");

        assertThat(keys).isNotEmpty();
        assertThat(keys).allSatisfy(key -> assertThat(redis.getExpire(key)).isPositive());
    }

    @Test
    void dedupKeyIsStoredWithTheConfiguredTtl() throws Exception {
        Set<String> before = redis.keys("dedup:*");

        postAlert(alertJson("ttl-" + UUID.randomUUID(), "pay-1", Instant.now()));

        Set<String> created = new HashSet<>(redis.keys("dedup:*"));
        created.removeAll(before);

        assertThat(created).hasSize(1);
        String key = created.iterator().next();
        assertThat(redis.getExpire(key)).isBetween(290L, 300L);
    }

    
    
}
