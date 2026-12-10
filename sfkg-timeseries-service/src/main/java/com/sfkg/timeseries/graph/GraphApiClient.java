package com.sfkg.timeseries.graph;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sfkg.timeseries.client.GrpcRetryExecutor;
import com.sfkg.timeseries.common.BusinessException;
import com.sfkg.timeseries.common.RetryableDownstreamException;
import com.sfkg.timeseries.config.GraphApiProperties;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.springframework.stereotype.Component;

@Component
public class GraphApiClient {
    private static final String NS = "http://gbuilder.org/knowledge/";
    private static final TypeReference<Map<String, Object>> MAP = new TypeReference<>() {};
    private final GraphApiProperties properties;
    private final ObjectMapper json;
    private final GrpcRetryExecutor retries;
    private final HttpClient http;

    public GraphApiClient(GraphApiProperties properties, ObjectMapper json, GrpcRetryExecutor retries) {
        this.properties = properties;
        this.json = json;
        this.retries = retries;
        this.http = HttpClient.newBuilder()
                .connectTimeout(Duration.ofMillis(Math.max(1, properties.getTimeoutMillis()))).build();
    }

    public record Entity(String id, String name, String type, String description,
                         Map<String, Object> attributes) {}

    public void validateConfiguration() {
        if (properties.getBearerToken() == null || properties.getBearerToken().isBlank()
                || properties.getSceneIds() == null || !properties.getSceneIds().matches("[A-Za-z0-9_-]+(\\s*,\\s*[A-Za-z0-9_-]+)*")) {
            throw new BusinessException("graph-api bearer-token and scene-ids are required");
        }
    }

    public Optional<Entity> findEntity(String graphId, String name) {
        // Query by exact literal and graph namespace; never infer an entity ID from its name.
        String query = "PREFIX gb: <" + NS + ">\n"
                + "SELECT ?entity ?name ?type ?description ?properties WHERE {\n"
                + "?entity gb:has_name ?name ; gb:has_type ?type .\n"
                + "FILTER(?name = " + literal(name) + ")\n"
                + "FILTER(STRSTARTS(STR(?entity), " + literal(NS + "graph/" + graphId + "/entity/") + "))\n"
                + "OPTIONAL { ?entity gb:has_description ?description . }\n"
                + "OPTIONAL { ?entity gb:properties_json ?properties . }\n} LIMIT 2";
        JsonNode result = call("POST", graphId, "/queries/execute",
                Map.of("language", "sparql", "query", query, "operator", "timeseries-service"));
        if (!result.path("rows").isArray() || result.path("truncated").asBoolean(false)) {
            throw new BusinessException("graph entity query returned incomplete rows");
        }
        if (result.path("rows").size() > 1) {
            throw new BusinessException("graph entity name is ambiguous: " + name);
        }
        if (result.path("rows").isEmpty()) return Optional.empty();
        JsonNode row = result.path("rows").get(0);
        String uri = cell(row, "entity");
        if (!name.equals(cell(row, "name")) || !uri.startsWith(NS + "graph/" + graphId + "/entity/")
                || cell(row, "type").isBlank()) {
            throw new BusinessException("graph entity query returned a mismatching entity");
        }
        Map<String, Object> attributes = new LinkedHashMap<>();
        String raw = cell(row, "properties");
        if (!raw.isBlank()) {
            try { attributes.putAll(json.readValue(raw, MAP)); }
            catch (IOException e) { throw new BusinessException("graph entity properties_json is invalid"); }
        }
        String id = Base64.getUrlEncoder().withoutPadding().encodeToString(uri.getBytes(StandardCharsets.UTF_8));
        return Optional.of(new Entity(id, name, cell(row, "type"), cell(row, "description"), attributes));
    }

    public Entity createEntity(String graphId, String name, String type, Map<String, Object> attributes) {
        JsonNode data = call("POST", graphId, "/entities", Map.of(
                "name", name, "type", type, "description", "timeseries-service managed node",
                "attributes", attributes, "note", "timeseries graph projection"));
        if (data.path("id").asText("").isBlank() || !name.equals(data.path("name").asText())
                || !type.equals(data.path("type").asText()) || !data.path("attributes").isObject()) {
            throw new BusinessException("graph create entity response is invalid");
        }
        return new Entity(data.path("id").asText(), name, type,
                data.path("description").asText(""), json.convertValue(data.path("attributes"), MAP));
    }

    public void updateAttributes(String graphId, Entity entity, Map<String, Object> patch) {
        Map<String, Object> attributes = new LinkedHashMap<>(entity.attributes());
        attributes.putAll(patch);
        call("PUT", graphId, "/entities/" + encode(entity.id()), Map.of(
                "name", entity.name(), "type", entity.type(), "description", entity.description(),
                "attributes", attributes, "note", "timeseries attribute update"));
    }

    public void link(String graphId, List<Map<String, Object>> relations) {
        for (int offset = 0; offset < relations.size(); offset += 100) {
            List<Map<String, Object>> batch = relations.subList(offset, Math.min(offset + 100, relations.size()));
            JsonNode data = call("POST", graphId, "/entities-and-relations/batch",
                    Map.of("entities", List.of(), "relations", batch));
            if (data.path("failedCount").asInt(-1) != 0 || data.path("notProcessedCount").asInt(-1) != 0
                    || !data.path("results").isArray() || data.path("results").size() != batch.size()) {
                throw new BusinessException("graph relation batch failed or was only partially processed");
            }
            for (JsonNode row : data.path("results")) {
                if (!List.of("created", "existing").contains(row.path("status").asText())
                        || !row.path("errorCode").isNull() && row.path("errorCode").asInt() != 0) {
                    throw new BusinessException("graph relation item failed; verify partial writes before retry");
                }
            }
        }
    }

    public static Map<String, Object> relation(String source, String target, String type) {
        return Map.of("sourceEntityId", source, "targetEntityId", target, "relationType", type);
    }

    private JsonNode call(String method, String graphId, String suffix, Object body) {
        validateConfiguration();
        String base = properties.getEndpoint().replaceAll("/+$", "");
        HttpRequest request = HttpRequest.newBuilder(URI.create(base + "/graphs/" + encode(graphId) + suffix))
                .timeout(Duration.ofMillis(Math.max(1, properties.getTimeoutMillis())))
                .header("Content-Type", "application/json")
                .header("Authorization", "Bearer " + properties.getBearerToken())
                .header("X-Scene-Ids", properties.getSceneIds())
                .header("X-Trace-Id", UUID.randomUUID().toString())
                .method(method, HttpRequest.BodyPublishers.ofString(literal(body), StandardCharsets.UTF_8)).build();
        return retries.execute("GraphAPI", method + " " + suffix, () -> {
            HttpResponse<String> response;
            try { response = http.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8)); }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new BusinessException("graph API request interrupted");
            }
            catch (IOException e) { throw new RetryableDownstreamException("graph API connection failed", e); }
            if (response.statusCode() >= 500 || response.statusCode() == 429) {
                throw new RetryableDownstreamException("graph API unavailable: HTTP " + response.statusCode());
            }
            if (response.statusCode() >= 400) {
                throw new BusinessException("graph API rejected request: HTTP " + response.statusCode());
            }
            JsonNode root;
            try { root = json.readTree(response.body()); }
            catch (IOException e) { throw new BusinessException("graph API returned invalid JSON"); }
            if (root != null && root.path("code").asInt(-1) == 2000007) {
                throw new RetryableDownstreamException("graph API dependency unavailable: code=2000007");
            }
            if (root == null) throw new BusinessException("graph API returned empty JSON");
            if (!root.has("code") || root.path("code").asInt(-1) != 0 || !root.has("data")
                    || root.path("data").isNull()) {
                throw new BusinessException("graph API business failure: code=" + root.path("code").asText("missing"));
            }
            return root.path("data");
        });
    }

    private String literal(Object value) {
        try { return json.writeValueAsString(value); }
        catch (IOException e) { throw new BusinessException("cannot serialize graph API request"); }
    }

    private static String cell(JsonNode row, String name) {
        JsonNode value = row.path(name);
        return value.isObject() ? value.path("value").asText("") : value.asText("");
    }

    private static String encode(String text) {
        return URLEncoder.encode(text, StandardCharsets.UTF_8).replace("+", "%20");
    }
}
