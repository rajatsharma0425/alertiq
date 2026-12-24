/**
 * Analysis: suggests a likely root cause for each incident using RAG.
 *
 * <p>Owns:
 * <ul>
 *   <li>Consumes incident events from the Kafka topic {@code incidents.events}.</li>
 *   <li>Keeps the knowledge base: runbooks and resolved incidents stored as embeddings in
 *       Postgres (pgvector); a newly resolved incident is embedded and added.</li>
 *   <li>For a new incident: embeds its description, retrieves the top-k most similar
 *       runbooks and past incidents, and gives them to the LLM with the incident.</li>
 *   <li>Requires structured JSON from the LLM (likelyCause, severity, confidence,
 *       citedRunbookId, suggestedNextSteps) and validates it: malformed JSON, confidence
 *       outside 0–1 or an unknown runbook ID marks the analysis as failed instead of
 *       saving bad data.</li>
 *   <li>Saves results in its own {@code incident_analysis} table, linked by incident ID.</li>
 *   <li>Wraps every LLM call in a timeout and a circuit breaker. If the LLM is slow or
 *       down, the incident simply has no suggestion; nothing else is affected.</li>
 *   <li>Analyses each incident once even when Kafka redelivers the event: an analysis
 *       keyed by incident ID is skipped if it already exists, avoiding paying for
 *       duplicate LLM calls.</li>
 * </ul>
 *
 * <p>Must not:
 * <ul>
 *   <li>Write the incident table or change an incident's severity or status. The AI only
 *       suggests; a human decides, because an LLM can be confidently wrong.</li>
 *   <li>Block the pipeline: if analysis is slow or down, ingestion, correlation and
 *       notification keep working, and events wait in Kafka until it catches up.</li>
 * </ul>
 */
package io.github.rajatsharma0425.alertiq.analysis;