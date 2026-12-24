/**
 * Notification: tells the owning team about each incident on their channels.
 *
 * <p>Owns:
 * <ul>
 *   <li>Consumes incident events from the Kafka topic {@code incidents.events}.</li>
 *   <li>Routes each incident to the team that owns its source (e.g. payment-service →
 *       payments on-call Slack channel). Routing rules live in a config file for now,
 *       a database table later if teams need to edit them.</li>
 *   <li>Survives channel outages: retries with exponential backoff (1s, 2s, 4s, 8s…);
 *       after 5 failed attempts moves the event to {@code incidents.events.DLT} so nothing
 *       is lost and the consumer moves on; and a circuit breaker stops calling a channel
 *       that keeps failing, then probes it later to check for recovery.</li>
 *   <li>Sends each notification once even when Kafka redelivers the event: a record keyed
 *       by (incident ID, channel) is saved, and an event whose key already exists is
 *       skipped (idempotent sends).</li>
 * </ul>
 *
 * <p>Must not:
 * <ul>
 *   <li>Change an incident; only {@code correlation} writes incidents.</li>
 *   <li>Block the pipeline: if notification is slow or down, ingestion and correlation
 *       keep working, and incident events wait in Kafka until it recovers.</li>
 *   <li>Wait for the AI suggestion before paging. The LLM is slow and can be down, so the
 *       page goes out immediately and the suggestion follows separately.</li>
 * </ul>
 */
package io.github.rajatsharma0425.alertiq.notification;