package io.github.rajatsharma0425.alertiq.common;

/**
 * Kafka topic names shared by producers and consumers, so both sides use one spelling.
 */
public final class KafkaTopics {

    /** Alerts accepted by ingestion; consumed by correlation. */
    public static final String ALERTS_RAW = "alerts.raw";

    private KafkaTopics() {
    }
}
