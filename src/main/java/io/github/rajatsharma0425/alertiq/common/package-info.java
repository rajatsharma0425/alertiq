/**
 * Common: shared building blocks used by two or more packages, containing no business rules.
 *
 * <p>Owns:
 * <ul>
 *   <li>One error format for every endpoint: ProblemDetail (RFC 9457) via a global exception
 *       handler, so clients handle a single error shape.</li>
 *   <li>The Kafka message classes shared by producers and consumers (e.g. the alert and
 *       incident events), kept as plain data records with no logic.</li>
 *   <li>A {@code Clock} bean: the real clock in production, a fixed or adjustable one in
 *       tests, so time windows can be tested without waiting.</li>
 * </ul>
 *
 * <p>Must not:
 * <ul>
 *   <li>Import from any feature package. Dependencies point one way only (features → common),
 *       which prevents cycles.</li>
 *   <li>Hold business rules, even ones several packages want to call. Building the dedup key
 *       belongs to ingestion and grouping logic to correlation, not here.</li>
 * </ul>
 */
package io.github.rajatsharma0425.alertiq.common;

