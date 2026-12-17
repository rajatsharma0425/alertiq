/**
 * Correlation: ...one line: what is this package's job?...
 *
 * <p>Owns:
 * <ul>
 *   <li>Q1. Where do alerts come from? Which Kafka topic does it read?</li>
 *   <li>Q2. What does it do with each alert? (Think: the time window and the fingerprint
 *       from your brief.)</li>
 *   <li>Q3. Which database tables does it write to? Is it the only package allowed to
 *       write them?</li>
 *   <li>Q4. Kafka redelivery. You already decided this: write your option B in one line.</li>
 *   <li>Q5. Two consumers handling alerts with the same fingerprint at the same moment.
 *       What must never happen, and which two mechanisms from your brief prevent it?</li>
 *   <li>Q6. After an incident is created, who needs to know, and how does correlation
 *       tell them?</li>
 * </ul>
 *
 * <p>Must not:
 * <ul>
 *   <li>Q7. Should correlation call Slack/email, or the LLM, directly? Why not?</li>
 *   <li>Q8. Should correlation accept HTTP requests from monitored services?</li>
 * </ul>
 */
package io.github.rajatsharma0425.alertiq.correlation;