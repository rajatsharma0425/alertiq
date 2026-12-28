package io.github.rajatsharma0425.alertiq.ingestion;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.jayway.jsonpath.DocumentContext;
import com.jayway.jsonpath.JsonPath;
import io.github.rajatsharma0425.alertiq.TestcontainersConfiguration;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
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

    private AlertsRawReader reader;

    @BeforeEach
    void setUp() {
        reader = new AlertsRawReader(kafka.getBootstrapServers());
    }
    
    @AfterEach
    void tearDown() {
        reader.close();
    }

    private String validAlertJson(){
        return """
            {"alertName": "DbConnectionTimeout",
                  "severity": "critical",
                  "message": "Timed out acquiring connection after 30s",
                  "labels": { "env": "Prod", "host": "pay-7f9c" },
                  "occurredAt": "%s"
        }
        """.formatted(Instant.now());
    }

    private String postValidAlert(Instant occurredAt) throws Exception {
        String response = mockMvc.perform(post("/api/v1/alerts")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("X-Source", "payment-service")
                        .content(validAlertJson()))
                        .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.alertId").exists())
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
        Instant occurredAt = Instant.now().truncatedTo(ChronoUnit.MILLIS);

        String alertId = postValidAlert(occurredAt);

        ConsumerRecord<String, String> record = reader
                .await(r -> r.value().contains(alertId), Duration.ofSeconds(15))
                .orElseThrow(() -> new AssertionError("No message with alertId " + alertId));
        DocumentContext json = JsonPath.parse(record.value());
        System.out.println("sent     : " + occurredAt);
        System.out.println("on topic : " + json.read("$.occurredAt", String.class));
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

    
}
