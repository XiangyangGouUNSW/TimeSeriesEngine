package com.sfkg.timeseries.common;

import java.util.Locale;
import java.util.Set;

/**
 * Canonical REST enum values. All enum values exposed by the API are uppercase;
 * input normalization also accepts legacy lowercase spellings.
 */
public final class EnumValues {

    public static final Set<String> DATA_TYPES = Set.of("DOUBLE", "INT64", "BOOL", "STRING");
    public static final Set<String> SERIES_KINDS = Set.of("CONTINUOUS", "DISCRETE", "CATEGORICAL");
    public static final Set<String> ACCESS_STATUSES = Set.of("ENABLE", "DISABLE");
    public static final Set<String> EFFECTIVE_STATUSES = Set.of("ENABLE", "DISABLE");
    public static final Set<String> CONFIRM_STATUSES = Set.of("PENDING", "CONFIRMED", "REJECTED");
    public static final Set<String> HANDLE_STATUSES = Set.of("UNHANDLED", "PROCESSING", "HANDLED", "CLOSED");
    public static final Set<String> EVENT_TYPES = Set.of(
            "ANOMALY", "WARNING", "HISTORY_ANOMALY", "ALERT", "PREDICTION");
    public static final Set<String> EVENT_LEVELS = Set.of("LOW", "MEDIUM", "HIGH", "CRITICAL");
    public static final Set<String> RELATION_TYPES = Set.of("CAUSE", "CAUSAL", "CORRELATION", "ASSOCIATION");
    public static final Set<String> AGGREGATIONS = Set.of(
            "SAMPLE", "AVERAGE", "MAXIMUM", "MINIMUM", "RATE", "COUNT", "LATEST");
    public static final Set<String> DETECT_METHODS = Set.of(
            "CONSTRAINT_CHECK",
            "DISCRETE_OUTLIER",
            "TREND_SHIFT",
            "CAUSAL_PATTERN",
            "MUTUAL_COUPLING",
            "HISTORICAL_MATCH");
    public static final Set<String> TASK_STATUSES = Set.of("ENABLED", "DISABLED", "ERROR");
    public static final Set<String> OFFSETS = Set.of("EARLIEST", "LATEST");
    public static final Set<String> SECURITY_PROTOCOLS = Set.of("SASL_SSL", "SASL_PLAINTEXT");
    public static final Set<String> SASL_MECHANISMS = Set.of("SCRAM-SHA-256", "SCRAM-SHA-512");

    private EnumValues() {
    }

    public static String upper(String value) {
        if (value == null) {
            return null;
        }
        return value.trim().toUpperCase(Locale.ROOT);
    }

    public static String dataType(String value) {
        return upper(value);
    }

    public static String seriesKind(String value) {
        return upper(value);
    }

    public static String confirmStatus(String value) {
        String normalized = upper(value);
        return "CANDIDATE".equals(normalized) ? "PENDING" : normalized;
    }

    public static String accessStatus(String value) {
        String normalized = upper(value);
        if ("ENABLED".equals(normalized)) {
            return "ENABLE";
        }
        if ("DISABLED".equals(normalized)) {
            return "DISABLE";
        }
        return normalized;
    }

    public static String effectiveStatus(String value) {
        return accessStatus(value);
    }

    public static String handleStatus(String value) {
        return upper(value);
    }

    public static String taskStatus(String value) {
        String normalized = upper(value);
        if ("ENABLE".equals(normalized)) {
            return "ENABLED";
        }
        if ("DISABLE".equals(normalized)) {
            return "DISABLED";
        }
        return normalized;
    }

    public static String eventType(String value) {
        return upper(value);
    }

    public static String eventSource(String value) {
        return upper(value);
    }

    public static String eventLevel(String value) {
        return upper(value);
    }

    public static String relationType(String value) {
        return upper(value);
    }

    public static String aggregation(String value) {
        return upper(value);
    }

    public static String detectMethod(String value) {
        return upper(value);
    }

    public static String modelKey(String value) {
        return upper(value);
    }

    public static String offset(String value) {
        return upper(value);
    }

    public static String securityProtocol(String value) {
        return upper(value);
    }

    public static String saslMechanism(String value) {
        return upper(value);
    }

    public static String valueType(String value) {
        return upper(value);
    }
}
