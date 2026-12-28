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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class GraphApiClient {
    private static final Logger LOG = LoggerFactory.getLogger(GraphApiClient.class);
    static final String NS = "http://gbuilder.org/knowledge/";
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
                // 图谱平台（uvicorn/h11）不支持 h2c；Java HttpClient 默认尝试 HTTP/2 会收到 400 "Invalid HTTP request received."
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofMillis(Math.max(1, properties.getTimeoutMillis()))).build();
    }

    public record Entity(String id, String name, String type, String description,
                         Map<String, Object> attributes) {
        String iri() {
            return new String(Base64.getUrlDecoder().decode(id), StandardCharsets.UTF_8);
        }
    }

    public void validateConfiguration() {
        // 图谱内部接口关闭鉴权时可以不配 bearer-token；仅保留 scene-ids 校验。
        if (properties.getSceneIds() == null || !properties.getSceneIds().matches("[A-Za-z0-9_-]+(\\s*,\\s*[A-Za-z0-9_-]+)*")) {
            throw new BusinessException("graph-api scene-ids are required");
        }
    }

    public Optional<Entity> findEntity(String graphId, String name) {
        return findEntity(graphId, "FILTER(?name = " + literal(name) + ")\n", name, null);
    }

    public Optional<Entity> findEntityByDeviceKey(String graphId, String key) {
        // Only an empty result permits legacy lookup. Ambiguity or a failed detail check must stop binding.
        String value = literal(key);
        return findEntity(graphId, deviceFilter("prop_", value), null, key)
                .or(() -> findEntity(graphId, deviceFilter("property/", value), null, key));
    }

    private static String deviceFilter(String prefix, String value) {
        return "{ ?entity <" + NS + prefix + "deviceKey> " + value + " . } UNION "
                + "{ ?entity <" + NS + prefix + "deviceCode> " + value + " . }\n";
    }

    private Optional<Entity> findEntity(String graphId, String filter, String name, String deviceKey) {
        // Query by exact literal and graph namespace; never infer an entity ID from its name.
        // 图谱 queries/execute 只接受 SELECT 开头的只读查询，不能用 PREFIX，因此这里写全 IRI。
        String query = "SELECT DISTINCT ?entity ?name ?type WHERE {\n"
                + "?entity <" + NS + "has_name> ?name ; <" + NS + "has_type> ?type .\n"
                + "FILTER(STRSTARTS(STR(?entity), " + literal(NS + "graph/" + graphId + "/entity/") + "))\n"
                + filter + "} LIMIT 2";
        JsonNode result = call("POST", graphId, "/queries/execute",
                Map.of("language", "sparql", "query", query, "operator", "timeseries-service"));
        if (!result.path("rows").isArray() || result.path("truncated").asBoolean(false)) {
            throw new BusinessException("graph entity query returned incomplete rows");
        }
        if (result.path("rows").size() > 1) {
            throw new BusinessException("graph device lookup is ambiguous");
        }
        if (result.path("rows").isEmpty()) return Optional.empty();
        JsonNode row = result.path("rows").get(0);
        String uri = cell(row, "entity");
        if ((name != null && !name.equals(cell(row, "name"))) || !uri.startsWith(NS + "graph/" + graphId + "/entity/")
                || cell(row, "type").isBlank()) {
            throw new BusinessException("graph entity query returned a mismatching entity");
        }
        String id = Base64.getUrlEncoder().withoutPadding().encodeToString(uri.getBytes(StandardCharsets.UTF_8));
        // Read all attributes before any PUT, including fields that are absent from the SPARQL projection.
        JsonNode detail = call("GET", graphId, "/entities/" + encode(id), null);
        if (!id.equals(detail.path("id").asText()) || !cell(row, "name").equals(detail.path("name").asText())
                || !cell(row, "type").equals(detail.path("type").asText()) || !detail.path("attributes").isObject()) {
            throw new BusinessException("graph entity detail is incomplete or does not match query");
        }
        Map<String, Object> attributes = json.convertValue(detail.path("attributes"), MAP);
        if (deviceKey != null && !deviceKey.equals(attributes.get("deviceKey"))
                && !deviceKey.equals(attributes.get("deviceCode"))) {
            throw new BusinessException("graph device lookup returned a mismatching device key");
        }
        return Optional.of(new Entity(id, cell(row, "name"), cell(row, "type"),
                detail.path("description").asText(""), attributes));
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

    public void unlink(String graphId, String source, String target, String type) {
        call("DELETE", graphId, "/relations", relation(source, target, type));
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
        HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(base + "/graphs/" + encode(graphId) + suffix))
                .timeout(Duration.ofMillis(Math.max(1, properties.getTimeoutMillis())))
                .header("Content-Type", "application/json")
                .header("X-Scene-Ids", properties.getSceneIds())
                .header("X-Trace-Id", UUID.randomUUID().toString())
                .method(method, "GET".equals(method) ? HttpRequest.BodyPublishers.noBody()
                        : HttpRequest.BodyPublishers.ofString(literal(body), StandardCharsets.UTF_8));
        if (properties.getBearerToken() != null && !properties.getBearerToken().isBlank()) {
            builder.header("Authorization", "Bearer " + properties.getBearerToken());
        }
        HttpRequest request = builder.build();
        return retries.execute("GraphAPI", method + " " + suffix, () -> {
            HttpResponse<String> response;
            try { response = http.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8)); }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new BusinessException("graph API request interrupted");
            }
            catch (IOException e) { throw new RetryableDownstreamException("graph API connection failed", e); }
            JsonNode root = null;
            try { root = json.readTree(response.body()); }
            catch (IOException ignored) { /* non-JSON error body */ }
            // 图谱平台在“RDF 已保存、TuGraph 增量同步失败”时返回 2000007；
            // 此时写入已生效（平台可用“重新同步”恢复索引），不应让 S 端实例创建失败。
            if (root != null && root.path("code").asInt(-1) == 2000007) {
                String message = root.path("msg").asText("");
                if (message.contains("RDF 修订已保存")) {
                    LOG.warn("graph API saved RDF but TuGraph sync failed; continue: {}", message);
                    return root.path("data");
                }
                throw new RetryableDownstreamException("graph API dependency unavailable: code=2000007");
            }
            if (response.statusCode() >= 500 || response.statusCode() == 429) {
                LOG.warn("graph API {} {} unavailable: HTTP {} body={}", method, suffix, response.statusCode(), response.body());
                throw new RetryableDownstreamException("graph API unavailable: HTTP " + response.statusCode());
            }
            if (response.statusCode() >= 400) {
                LOG.warn("graph API {} {} rejected: HTTP {} body={}", method, suffix, response.statusCode(), response.body());
                throw new BusinessException("graph API rejected request: HTTP " + response.statusCode());
            }
            if (root == null) throw new BusinessException("graph API returned invalid JSON");
            if (!root.has("code") || root.path("code").asInt(-1) != 0 || !root.has("data")
                    || root.path("data").isNull()) {
                LOG.warn("graph API {} {} business failure: code={} msg={}", method, suffix,
                        root.path("code").asText("missing"), root.path("msg").asText(""));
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
