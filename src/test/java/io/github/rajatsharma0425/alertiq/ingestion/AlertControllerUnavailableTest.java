package io.github.rajatsharma0425.alertiq.ingestion;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

import java.time.Instant;

import io.github.rajatsharma0425.alertiq.common.ServiceUnavailableException;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(AlertController.class)
class AlertControllerUnavailableTest {

    @Autowired
    MockMvc mockMvc;

    @MockitoBean
    IngestionService ingestionService;

    @MockitoBean
    RateLimiter rateLimiter;

    @BeforeEach
    void allowRequests() {
        when(rateLimiter.tryAcquire(anyString())).thenReturn(RateLimitDecision.ALLOWED);
    }

    @Test
    void returns503WhenAlertCannotBePublished() throws Exception {
        when(ingestionService.ingest(any(AlertRequest.class), anyString()))
        .thenThrow(new ServiceUnavailableException("Kafka down", new RuntimeException("boom")));

        String body = """
                {
                  "alertName": "DbConnectionTimeout",
                  "severity": "CRITICAL",
                  "labels": { "env": "prod" },
                  "occurredAt": "%s"
                }
                """.formatted(Instant.now());
                
        mockMvc.perform(post("/api/v1/alerts")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("X-Source", "payment-service")
                        .content(body))
                .andExpect(status().isServiceUnavailable())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.status").value(503))
                .andExpect(jsonPath("$.title").value("Service Unavailable"))
                .andExpect(jsonPath("$.detail").value("Alert could not be accepted right now, please retry"));
    }
    
}
