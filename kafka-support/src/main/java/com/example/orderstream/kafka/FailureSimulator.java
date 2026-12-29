package com.example.orderstream.kafka;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;

import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Deterministic technical failures, driven by the orderId, for demonstrating
 * retries and dead-letter topics:
 *
 * <ul>
 *   <li>{@code FAIL-<SERVICE>-TRANSIENT-<n>-...} fails the first {@code n} attempts
 *       at handling each event in that service, then succeeds.</li>
 *   <li>{@code FAIL-<SERVICE>-PERMANENT-...} always fails with a permanent error.</li>
 * </ul>
 *
 * {@code <SERVICE>} is ORDER, INVENTORY, PAYMENT or NOTIFICATION, derived from
 * {@code spring.application.name}. Other services handle the order normally.
 * Disable with {@code orderstream.failure-simulation.enabled=false}.
 */
public class FailureSimulator {

    private static final Logger log = LoggerFactory.getLogger(FailureSimulator.class);
    private static final Pattern DIRECTIVE =
            Pattern.compile("^FAIL-([A-Z]+)-(?:TRANSIENT-(\\d+)|(PERMANENT))(?:-.*)?$");

    private final boolean enabled;
    private final String service;
    private final Map<String, AtomicInteger> attempts = new ConcurrentHashMap<>();

    public FailureSimulator(
            @Value("${orderstream.failure-simulation.enabled:true}") boolean enabled,
            @Value("${spring.application.name}") String applicationName) {
        this.enabled = enabled;
        this.service = applicationName.replace("-service", "").toUpperCase(Locale.ROOT);
    }

    /**
     * Throws if the orderId asks this service to fail.
     *
     * @param orderId    may carry a failure directive
     * @param attemptKey identifies one delivery target, normally the eventId
     */
    public void apply(String orderId, String attemptKey) {
        if (!enabled || orderId == null) {
            return;
        }
        Matcher matcher = DIRECTIVE.matcher(orderId);
        if (!matcher.matches() || !matcher.group(1).equals(service)) {
            return;
        }
        int attempt = attempts.computeIfAbsent(attemptKey, key -> new AtomicInteger()).incrementAndGet();

        if (matcher.group(3) != null) {
            log.warn("[SIMULATED] permanent failure for order {} (attempt {})", orderId, attempt);
            throw new PermanentEventException("Simulated permanent failure for order " + orderId);
        }
        int failures = Integer.parseInt(matcher.group(2));
        if (attempt <= failures) {
            log.warn("[SIMULATED] transient failure {}/{} for order {}", attempt, failures, orderId);
            throw new TransientEventException(
                    "Simulated transient failure " + attempt + "/" + failures + " for order " + orderId);
        }
        log.info("[SIMULATED] order {} succeeds on attempt {}", orderId, attempt);
    }

    /** Number of handling attempts seen for the key (for tests). */
    public int attempts(String attemptKey) {
        AtomicInteger count = attempts.get(attemptKey);
        return count == null ? 0 : count.get();
    }
}
