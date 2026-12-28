package io.github.rajatsharma0425.alertiq.ingestion;

import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import io.github.rajatsharma0425.alertiq.common.AlertEvent;
import io.github.rajatsharma0425.alertiq.common.KafkaTopics;
import io.github.rajatsharma0425.alertiq.common.ServiceUnavailableException;   

@Component
class AlertPublisher {
    // Worst case a client waits: max.block.ms (2s, waiting for metadata in send())
    // + ACK_TIMEOUT (6s, waiting for the broker's ack) ≈ 8s, then 503.
    private static final Duration ACK_TIMEOUT = Duration.ofSeconds(6);
    private final KafkaTemplate<String, AlertEvent> kafkaTemplate;

    AlertPublisher(KafkaTemplate<String, AlertEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    void publish(AlertEvent event) {
        try {
            kafkaTemplate
                    .send(KafkaTopics.ALERTS_RAW, event.fingerprint(), event)
                    .get(ACK_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ServiceUnavailableException("Interrupted while publishing alert", e);
        } catch (ExecutionException | TimeoutException | KafkaException e) {
            throw new ServiceUnavailableException("Could not publish alert to Kafka", e);
        }
    }
}
