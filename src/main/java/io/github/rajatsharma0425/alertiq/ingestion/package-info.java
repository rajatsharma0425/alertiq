/**
 * Ingestion: receives, checks, protects and publishes alerts to Kafka.
 *
 * <p>Owns:
 * <ul>
 *   <li>Accepts alerts via HTTP POST to a REST endpoint ({@code /api/v1/alerts}).</li>
 *   <li>Rejects invalid requests with 400 Bad Request: a missing required field, an
 *       unknown severity, a timestamp in the future, or an oversized payload
 *       (Bean Validation, e.g. {@code @NotBlank}).</li>
 *   <li>Rate-limits each source separately with a token bucket, returning
 *       429 Too Many Requests when the bucket is empty. Bucket state is kept in Redis
 *       so all AlertIQ instances share one count per source.</li>
 *   <li>Rejects client retries using a dedup key, a hash of (source, fingerprint,
 *       time bucket), stored in Redis with SET NX and a TTL so keys expire. This only
 *       catches client retries; Kafka redeliveries are handled in {@code correlation}.</li>
 *   <li>Publishes accepted alerts to the Kafka topic {@code alerts.raw}, which
 *       {@code correlation} consumes to group alerts into incidents.</li>
 * </ul>
 *
 * <p>Must not:
 * <ul>
 *   <li>Read or write the incident table; that belongs to {@code correlation}.</li>
 *   <li>Wait for an alert to be grouped into an incident. It returns 202 Accepted as soon
 *       as the alert is published to Kafka: accepted for processing, not processed yet.</li>
 *   <li>Call Slack, email or the LLM. They are slow external systems that can be down,
 *       and ingestion must stay fast and keep accepting alerts when they are.</li>
 * </ul>
 */
package io.github.rajatsharma0425.alertiq.ingestion;