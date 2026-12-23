package com.sfkg.timeseries.access;

import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sfkg.timeseries.common.EnumValues;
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
                     Long samplingIntervalMs, String graphAttributeName, String propertyIri,
                     String displayName, String description) {
        Attribute {
            if (categoryId != null && categoryId.isBlank()) categoryId = null;
            dataType = EnumValues.dataType(text(dataType, "dataType"));
            seriesKind = EnumValues.seriesKind(text(seriesKind, "seriesKind"));
            check(EnumValues.DATA_TYPES.contains(dataType), "Invalid dataType");
            check(EnumValues.SERIES_KINDS.contains(seriesKind), "Invalid seriesKind");
            check(samplingIntervalMs == null || samplingIntervalMs > 0, "Invalid samplingIntervalMs");
        }
    }
    record Table(String name, String ontologyVersionId, String ontologyObjectId, String ontologyObjectName, String timestampColumn,
                 Map<String,String> tags, Map<String,Attribute> attributes, String graphId) {
        Table {
            text(name,"name");
            if (ontologyObjectId == null || ontologyObjectId.isBlank()) ontologyObjectName = null;
            timestampColumn = timestampColumn == null ? "time" : text(timestampColumn,"timestampColumn");
            tags = tags == null ? Map.of() : tags;
            Map<String,String> normalizedTags = new LinkedHashMap<>();
            tags.forEach((tagName, type) -> normalizedTags.put(tagName, EnumValues.dataType(type)));
            tags = normalizedTags;
            check(tags.values().stream().allMatch(v -> v != null && EnumValues.DATA_TYPES.contains(v)), "Invalid tag type");
            check(attributes != null && !attributes.isEmpty() && !attributes.containsValue(null), "Missing attributes");
        }
    }
    record Device(String taskId, String productKey, String deviceKey, String name,
                  Map<String,Object> tags, String ontologyInstanceId, String ontologyInstanceName) {
        Device {
            if (ontologyInstanceId == null || ontologyInstanceId.isBlank()) ontologyInstanceName = null;
            if (taskId != null) key(taskId);
            text(productKey,"productKey"); text(deviceKey,"deviceKey"); text(name,"name");
            tags = tags == null ? Map.of() : tags;
        }
        private static boolean validInteger(Object value) {
            if (value instanceof Integer || value instanceof Long) return true;
            if (!(value instanceof String s) || !s.matches("-?[0-9]+")) return false;
            try { Long.parseLong(s); return true; }
            catch (NumberFormatException ex) { return false; }
        }
        boolean matches(Table table) {
            return tags.entrySet().stream().allMatch(e -> switch(table.tags.getOrDefault(e.getKey(),"")) {
                case "BOOL" -> e.getValue() instanceof Boolean;
                case "INT64" -> validInteger(e.getValue());
                case "DOUBLE" -> e.getValue() instanceof Number n && Double.isFinite(n.doubleValue());
                case "STRING" -> e.getValue() instanceof String;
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
            offset = offset == null ? "EARLIEST" : EnumValues.offset(offset);
            securityProtocol = EnumValues.securityProtocol(securityProtocol);
            saslMechanism = EnumValues.saslMechanism(saslMechanism);
            check(EnumValues.OFFSETS.contains(offset), "Invalid offset");
            check(EnumValues.SECURITY_PROTOCOLS.contains(securityProtocol), "Invalid securityProtocol");
            check(EnumValues.SASL_MECHANISMS.contains(saslMechanism), "Invalid saslMechanism");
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

    static void normalizeCatalogNode(String kind, ObjectNode node) {
        if (node == null) {
            return;
        }
        if (TABLE.equals(kind)) {
            normalizeTableNode(node);
        } else if (TASK.equals(kind)) {
            normalizeTaskNode(node);
        }
    }

    static void normalizeLegacyNode(ObjectNode node) {
        if (node == null) {
            return;
        }
        normalizeTaskNode(node);
        JsonNode products = node.get("products");
        if (products != null && products.isObject()) {
            products.fields().forEachRemaining(entry -> {
                if (entry.getValue() instanceof ObjectNode table) {
                    normalizeTableNode(table);
                }
            });
        }
    }

    private static void normalizeTableNode(ObjectNode node) {
        if (node.get("attributes") instanceof ObjectNode attributes) {
            attributes.fields().forEachRemaining(entry -> {
                if (entry.getValue() instanceof ObjectNode attribute) {
                    putUpperIfPresent(attribute, "dataType");
                    putUpperIfPresent(attribute, "seriesKind");
                }
            });
        }
        if (node.get("tags") instanceof ObjectNode tags) {
            List<String> names = new ArrayList<>();
            tags.fieldNames().forEachRemaining(names::add);
            for (String name : names) {
                JsonNode value = tags.get(name);
                if (value != null && value.isTextual()) {
                    tags.put(name, EnumValues.dataType(value.asText()));
                }
            }
        }
    }

    private static void normalizeTaskNode(ObjectNode node) {
        if (node.has("offset") && node.get("offset").isTextual()) {
            node.put("offset", EnumValues.offset(node.get("offset").asText()));
        }
        putUpperIfPresent(node, "securityProtocol");
        putUpperIfPresent(node, "saslMechanism");
    }

    private static void putUpperIfPresent(ObjectNode node, String field) {
        if (node.has(field) && node.get(field).isTextual()) {
            String value = node.get(field).asText();
            node.put(field, switch (field) {
                case "dataType" -> EnumValues.dataType(value);
                case "seriesKind" -> EnumValues.seriesKind(value);
                default -> EnumValues.upper(value);
            });
        }
    }
}
