/**
 * Correlation: groups alerts from Kafka into incidents.
 *
 * <p>Owns:
 * <ul>
 *   <li>Consumes alerts from the Kafka topic {@code alerts.raw}.</li>
 *   <li>Attaches each alert to the open incident with the same fingerprint within a
 *       time window, or creates a new incident if there is none.</li>
 *   <li>Writes the incident and alert tables; it is the only package that does.</li>
 *   <li>Processes each alert once even when Kafka redelivers it: the alert is saved with
 *       a unique alert ID in the same transaction as the incident update, so a duplicate
 *       fails the insert and is skipped (idempotent consumer).</li>
 *   <li>Never creates two open incidents for the same fingerprint, even with parallel
 *       consumers: a unique constraint stops duplicate creation (the loser retries and
 *       joins the existing incident), and {@code @Version} optimistic locking stops
 *       lost updates to the same incident.</li>
 *   <li>Publishes incident events to the Kafka topic {@code incidents.events}, so
 *       notification and analysis run independently and their failures never block
 *       correlation.</li>
 *   <li>Owns the incident lifecycle: people acknowledge and resolve incidents through
 *       correlation's API (authenticated with JWT), so every incident write passes the
 *       same version and constraint checks.</li>
 * </ul>
 *
 * <p>Must not:
 * <ul>
 *   <li>Call Slack, email or the LLM. They are slow and can be down; waiting on them
 *       would make correlation fall behind while alerts pile up in Kafka.</li>
 *   <li>Accept HTTP requests from monitored services; alerts arrive only through
 *       {@code ingestion} and Kafka.</li>
 * </ul>
 */
package io.github.rajatsharma0425.alertiq.correlation;