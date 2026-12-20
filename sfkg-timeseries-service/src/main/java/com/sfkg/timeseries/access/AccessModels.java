package com.sfkg.timeseries.access;

import com.fasterxml.jackson.databind.*;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.ZoneId;
import java.util.*;
import java.util.stream.Collectors;

final class AccessModels {
    static final ObjectMapper JSON = new ObjectMapper()
            .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT);
    static final String TABLE = "super table", DEVICE = "device", TASK = "task";

    static class Failure extends RuntimeException {
        final int status;
        Failure(int status, String detail) { super(detail); this.status = status; }
    }
    static void check(boolean ok, String reason) {
        if (!ok) throw new Failure(422, reason);
    }
    static void conflict(boolean ok, String reason) {
        if (!ok) throw new Failure(409, reason);
    }
    static String text(String value, String name) {
        check(value != null && !value.isBlank(), "Missing or invalid " + name);
        return value;
    }
    static String key(String value) {
        check(value != null && value.matches("[a-zA-Z0-9_-]{1,128}"), "Invalid catalog key");
        return value;
    }
    static <T> T parse(Object body, Class<T> type) {
        try {
            T result = JSON.convertValue(body, type);
            check(result != null, "Missing body");
            return result;
        } catch (IllegalArgumentException e) {
            Throwable cause = e;
            while (cause.getCause() != null) cause = cause.getCause();
            if (cause instanceof Failure f) throw f;
            throw new Failure(422, "Invalid " + type.getSimpleName() + " fields");
        }
    }

    // Python json.dumps(parts, ensure_ascii=False) uses a space after each comma.
    static String stableId(String... parts) {
        try {
            String input = Arrays.stream(parts).map(s -> JSON.valueToTree(s).toString())
                    .collect(Collectors.joining(", ", "[", "]"));
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(input.getBytes(StandardCharsets.UTF_8)));
        } catch (java.security.NoSuchAlgorithmException e) { throw new IllegalStateException(e); }
    }

    record Attribute(String categoryId, String dataType, String seriesKind, String unit,
                     long samplingIntervalMs, String graphAttributeName, String propertyIri) {
        Attribute {
            if (categoryId != null && categoryId.isBlank()) categoryId = null;
            check(List.of("double","int64","bool","string").contains(text(dataType,"dataType")), "Invalid dataType");
            check(List.of("CONTINUOUS","DISCRETE").contains(text(seriesKind,"seriesKind")), "Invalid seriesKind");
            check(unit != null && samplingIntervalMs > 0, "Invalid unit or samplingIntervalMs");
        }
    }
    record Table(String name, String ontologyVersionId, String ontologyObjectId, String ontologyObjectName, String timestampColumn,
                 Map<String,String> tags, Map<String,Attribute> attributes, String graphId) {
        Table {
            text(name,"name");
            if (ontologyObjectId == null || ontologyObjectId.isBlank()) ontologyObjectName = null;
            timestampColumn = timestampColumn == null ? "time" : text(timestampColumn,"timestampColumn");
            tags = tags == null ? Map.of() : tags;
            check(tags.values().stream().allMatch(v -> v != null && List.of("double","int64","bool","string").contains(v)), "Invalid tag type");
            check(attributes != null && !attributes.isEmpty() && !attributes.containsValue(null), "Missing attributes");
        }
    }
    record Device(String taskId, String productKey, String deviceKey, String name,
                  Map<String,Object> tags, String ontologyInstanceId, String ontologyInstanceName) {
        Device {
            if (ontologyInstanceId == null || ontologyInstanceId.isBlank()) ontologyInstanceName = null;
            key(taskId); text(productKey,"productKey"); text(deviceKey,"deviceKey"); text(name,"name");
            tags = tags == null ? Map.of() : tags;
        }
        boolean matches(Table table) {
            return tags.entrySet().stream().allMatch(e -> switch(table.tags.getOrDefault(e.getKey(),"")) {
                case "bool" -> e.getValue() instanceof Boolean;
                case "int64" -> e.getValue() instanceof Integer || e.getValue() instanceof Long;
                case "double" -> e.getValue() instanceof Number;
                case "string" -> e.getValue() instanceof String;
                default -> false;
            });
        }
    }
    record ConnectionSpec(List<String> brokers, String topic, String groupId, String offset,
                          String securityProtocol, String saslMechanism) {
        ConnectionSpec {
            check(brokers != null && !brokers.isEmpty(), "Missing brokers");
            for (String b : brokers) {
                check(b != null && b.matches("(?:[a-zA-Z0-9.-]+|\\[[0-9a-fA-F:]+\\]):[0-9]{1,5}"), "Invalid broker");
                int port = Integer.parseInt(b.substring(b.lastIndexOf(':') + 1));
                check(port > 0 && port <= 65535, "Invalid port");
            }
            text(topic,"topic"); text(groupId,"groupId");
            offset = offset == null ? "earliest" : offset;
            check(offset.equals("earliest") || offset.equals("latest"), "Invalid offset");
            check("SASL_SSL".equals(securityProtocol) || "SASL_PLAINTEXT".equals(securityProtocol), "Invalid securityProtocol");
            check("SCRAM-SHA-256".equals(saslMechanism) || "SCRAM-SHA-512".equals(saslMechanism), "Invalid saslMechanism");
        }
    }
    record Task(String dataSourceId, List<String> brokers, String topic, String groupId, String offset,
                String securityProtocol, String saslMechanism, String sourceTimeZone,
                List<String> productKeys, Boolean enabled) {
        Task {
            key(dataSourceId);
            offset = new ConnectionSpec(brokers,topic,groupId,offset,securityProtocol,saslMechanism).offset();
            ZoneId.of(text(sourceTimeZone,"sourceTimeZone"));
            check(productKeys != null && !productKeys.isEmpty(), "Missing productKeys");
            productKeys.forEach(k -> text(k,"productKey"));
            enabled = enabled == null || enabled;
        }
    }
    record RuntimeTask(String project, String id, Task task, Map<String,Table> products, long revision) {}
}
