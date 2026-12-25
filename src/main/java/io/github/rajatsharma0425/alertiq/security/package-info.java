/**
 * Security: authenticates people and monitored services, and enforces role-based access.
 *
 * <p>Owns:
 * <ul>
 *   <li>Authenticates people with a JWT: after login, AlertIQ issues a token signed with a
 *       key only it knows; each request carries the token, and AlertIQ verifies the
 *       signature without a database lookup (stateless).</li>
 *   <li>Three roles: VIEWER reads incidents; RESPONDER also acknowledges and resolves them;
 *       ADMIN also manages settings such as notification routing rules.</li>
 *   <li>Authenticates monitored services with one API key per source. The source is taken
 *       from the key, never from the request body, so one service can't impersonate
 *       another or use up its rate limit.</li>
 *   <li>Keeps the JWT signing key in an environment variable or a vault, never in Git.</li>
 * </ul>
 *
 * <p>Must not:
 * <ul>
 *   <li>Leave authentication to feature packages: one Spring Security filter chain checks
 *       every request before any controller runs, so no endpoint can forget the check.</li>
 *   <li>Log passwords, tokens or API keys, or store passwords and API keys as plain text;
 *       they are stored hashed (e.g. BCrypt).</li>
 * </ul>
 */
package io.github.rajatsharma0425.alertiq.security;