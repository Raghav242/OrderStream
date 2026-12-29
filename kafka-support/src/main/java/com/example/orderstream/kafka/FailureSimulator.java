package com.example.orderstream.kafka;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Deterministic technical failures for demonstrating retries, dead-letter
 * topics and replay. A failure is triggered by either:
 *
 * <ul>
 *   <li>an orderId directive: {@code FAIL-<SERVICE>-TRANSIENT-<n>-...} fails the
 *       first {@code n} attempts at handling each event in that service, and
 *       {@code FAIL-<SERVICE>-PERMANENT-...} always fails; or</li>
 *   <li>a runtime rule for an orderId, set on this service instance through
 *       {@code PUT /simulations/failures/{orderId}} and removed with
 *       {@code DELETE}. Removing a rule and replaying the DLT recovers the
 *       workflow.</li>
 * </ul>
 *
 * {@code <SERVICE>} is ORDER, INVENTORY, PAYMENT or NOTIFICATION, derived from
 * {@code spring.application.name}. Disable with
 * {@code orderstream.failure-simulation.enabled=false}. State is in memory and
 * per instance: it is a test tool, not business data.
 */
@Component
public class FailureSimulator {

    public enum Mode { TRANSIENT, PERMANENT }

    /** For TRANSIENT, {@code failures} is how many attempts per event fail; it is ignored for PERMANENT. */
    public record Rule(Mode mode, Integer failures) {
        public Rule {
            failures = failures == null ? 0 : failures;
        }
    }

    private static final Logger log = LoggerFactory.getLogger(FailureSimulator.class);
    private static final Pattern DIRECTIVE =
            Pattern.compile("^FAIL-([A-Z]+)-(?:TRANSIENT-(\\d+)|(PERMANENT))(?:-.*)?$");

    private final boolean enabled;
    private final String service;
    private final Map<String, Rule> rules = new ConcurrentHashMap<>();
    private final Map<String, AtomicInteger> attempts = new ConcurrentHashMap<>();
    private final Map<String, AtomicInteger> orderAttempts = new ConcurrentHashMap<>();

    public FailureSimulator(
            @Value("${orderstream.failure-simulation.enabled:true}") boolean enabled,
            @Value("${spring.application.name}") String applicationName) {
        this.enabled = enabled;
        this.service = applicationName.replace("-service", "").toUpperCase(Locale.ROOT);
    }

    /**
     * Throws if a rule or directive asks this service to fail for the order.
     *
     * @param orderId    may carry a failure directive
     * @param attemptKey identifies one delivery target, normally the eventId
     */
    public void apply(String orderId, String attemptKey) {
        if (!enabled || orderId == null) {
            return;
        }
        Rule rule = rules.getOrDefault(orderId, directive(orderId));
        if (rule == null) {
            return;
        }
        int attempt = attempts.computeIfAbsent(attemptKey, key -> new AtomicInteger()).incrementAndGet();
        orderAttempts.computeIfAbsent(orderId, key -> new AtomicInteger()).incrementAndGet();

        if (rule.mode() == Mode.PERMANENT) {
            log.warn("[SIMULATED] permanent failure for order {} (attempt {})", orderId, attempt);
            throw new PermanentEventException("Simulated permanent failure for order " + orderId);
        }
        if (attempt <= rule.failures()) {
            log.warn("[SIMULATED] transient failure {}/{} for order {}", attempt, rule.failures(), orderId);
            throw new TransientEventException(
                    "Simulated transient failure " + attempt + "/" + rule.failures() + " for order " + orderId);
        }
        log.info("[SIMULATED] order {} succeeds on attempt {}", orderId, attempt);
    }

    /** Sets the rule and resets the order's attempt count. */
    public void setRule(String orderId, Rule rule) {
        rules.put(orderId, rule);
        orderAttempts.remove(orderId);
    }

    public boolean removeRule(String orderId) {
        return rules.remove(orderId) != null;
    }

    public Map<String, Rule> rules() {
        return Map.copyOf(rules);
    }

    public String service() {
        return service;
    }

    /** Number of handling attempts seen for the key. */
    public int attempts(String attemptKey) {
        AtomicInteger count = attempts.get(attemptKey);
        return count == null ? 0 : count.get();
    }

    /** Attempts that met a rule or directive, per orderId, across all of the order's events. */
    public Map<String, Integer> attemptsByOrder() {
        return orderAttempts.entrySet().stream()
                .collect(java.util.stream.Collectors.toUnmodifiableMap(Map.Entry::getKey, e -> e.getValue().get()));
    }

    private Rule directive(String orderId) {
        Matcher matcher = DIRECTIVE.matcher(orderId);
        if (!matcher.matches() || !matcher.group(1).equals(service)) {
            return null;
        }
        return matcher.group(3) != null
                ? new Rule(Mode.PERMANENT, 0)
                : new Rule(Mode.TRANSIENT, Integer.parseInt(matcher.group(2)));
    }
}
