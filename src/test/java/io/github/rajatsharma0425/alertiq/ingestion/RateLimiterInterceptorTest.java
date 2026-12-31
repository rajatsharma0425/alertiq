package io.github.rajatsharma0425.alertiq.ingestion;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(AlertController.class)
class RateLimitInterceptorTest {

    @Autowired
    MockMvc mockMvc;

    @MockitoBean
    IngestionService ingestionService;

    @MockitoBean
    RateLimiter rateLimiter;

    private String validBody() {
        return """
                {
                  "alertName": "DbConnectionTimeout",
                  "severity": "CRITICAL",
                  "labels": { "env": "prod" },
                  "occurredAt": "%s"
                }
                """.formatted(Instant.now());
    }

    @Test
    void deniedRequestGets429WithProblemDetailAndRetryAfter() throws Exception {
        when(rateLimiter.tryAcquire("payment-service"))
                .thenReturn(RateLimitDecision.deniedFor(Duration.ofMillis(1500)));

        mockMvc.perform(post("/api/v1/alerts")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("X-Source", "payment-service")
                        .content(validBody()))
                .andExpect(status().isTooManyRequests())
                .andExpect(header().string(HttpHeaders.RETRY_AFTER, "2"))
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.status").value(429))
                .andExpect(jsonPath("$.title").value("Too Many Requests"));

        verifyNoInteractions(ingestionService);
    }

    @ParameterizedTest
    @CsvSource({"4,1", "1000,1", "1001,2", "1500,2", "2000,2"})
    void retryAfterIsRoundedUpToWholeSecondsWithAMinimumOfOne(long retryAfterMs, String expectedSeconds)
            throws Exception {
        when(rateLimiter.tryAcquire(anyString()))
                .thenReturn(RateLimitDecision.deniedFor(Duration.ofMillis(retryAfterMs)));

        mockMvc.perform(post("/api/v1/alerts")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("X-Source", "payment-service")
                        .content(validBody()))
                .andExpect(status().isTooManyRequests())
                .andExpect(header().string(HttpHeaders.RETRY_AFTER, expectedSeconds));
    }

    @Test
    void limitIsCheckedBeforeTheBodyIsParsed() throws Exception {
        when(rateLimiter.tryAcquire(anyString()))
                .thenReturn(RateLimitDecision.deniedFor(Duration.ofSeconds(1)));

        mockMvc.perform(post("/api/v1/alerts")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("X-Source", "payment-service")
                        .content("{ \"alertName\": \"broken\""))     // malformed JSON
                .andExpect(status().isTooManyRequests());
    }

    @Test
    void allowedRequestReachesTheController() throws Exception {
        UUID alertId = UUID.randomUUID();
        when(rateLimiter.tryAcquire(anyString())).thenReturn(RateLimitDecision.ALLOWED);
        when(ingestionService.ingest(any(AlertRequest.class), anyString())).thenReturn(alertId);

        mockMvc.perform(post("/api/v1/alerts")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("X-Source", "payment-service")
                        .content(validBody()))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.alertId").value(alertId.toString()));

        verify(rateLimiter).tryAcquire("payment-service");
    }

    @Test
    void requestWithoutSourceHeaderSkipsTheLimiterAndGets400() throws Exception {
        mockMvc.perform(post("/api/v1/alerts")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(validBody()))
                .andExpect(status().isBadRequest());

        verifyNoInteractions(rateLimiter);
    }
}