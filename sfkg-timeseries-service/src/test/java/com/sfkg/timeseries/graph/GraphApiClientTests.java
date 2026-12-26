package com.sfkg.timeseries.graph;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sfkg.timeseries.client.GrpcRetryExecutor;
import com.sfkg.timeseries.common.BusinessException;
import com.sfkg.timeseries.common.DownstreamUnavailableException;
import com.sfkg.timeseries.config.GraphApiProperties;
import com.sfkg.timeseries.config.RetryPolicyProperties;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class GraphApiClientTests {
    private final ObjectMapper json = new ObjectMapper();
    private HttpServer server;
    private GraphApiClient client;
    private final AtomicReference<String> response = new AtomicReference<>();
    private final AtomicReference<String> firstQueryResponse = new AtomicReference<>();
    private final AtomicReference<JsonNode> request = new AtomicReference<>();
    private final AtomicReference<String> auth = new AtomicReference<>();
    private final AtomicReference<String> scene = new AtomicReference<>();
    private final AtomicReference<String> detail = new AtomicReference<>();
    private final AtomicReference<String> detailPath = new AtomicReference<>();
    private final AtomicLong delay = new AtomicLong();

    @BeforeEach
    void start() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/internal/v1/graphs/g1", exchange -> {
            auth.set(exchange.getRequestHeaders().getFirst("Authorization"));
            scene.set(exchange.getRequestHeaders().getFirst("X-Scene-Ids"));
            boolean get = "GET".equals(exchange.getRequestMethod());
            if (get) detailPath.set(exchange.getRequestURI().getPath());
            else request.set(json.readTree(exchange.getRequestBody().readAllBytes()));
            try { Thread.sleep(delay.get()); }
            catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            String payload = get ? detail.get() : firstQueryResponse.getAndSet(null);
            if (payload == null) payload = response.get();
            byte[] body = payload.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.start();
        GraphApiProperties p = new GraphApiProperties();
        p.setEndpoint("http://127.0.0.1:" + server.getAddress().getPort() + "/internal/v1");
        p.setBearerToken("test-service-token");
        p.setSceneIds("scene-a");
        RetryPolicyProperties retry = new RetryPolicyProperties();
        retry.setBackoffSeconds(List.of());
        client = new GraphApiClient(p, json, new GrpcRetryExecutor(retry));
    }

    @AfterEach
    void stop() { server.stop(0); }

    private String mockEntity(String name, Map<String,String> attributes) throws Exception {
        String uri = "http://gbuilder.org/knowledge/graph/g1/entity/device1";
        String id = Base64.getUrlEncoder().withoutPadding().encodeToString(uri.getBytes(StandardCharsets.UTF_8));
        response.set(json.writeValueAsString(Map.of("code", 0, "data", Map.of("rows", List.of(
                Map.of("entity", uri, "name", name, "type", "Equipment"))))));
        detail.set(json.writeValueAsString(Map.of("code", 0, "data", Map.of("id", id, "name", name,
                "type", "Equipment", "description", "pump info", "attributes", attributes))));
        return id;
    }

    @Test
    void exactNameQueryEscapesInputAndSendsServiceHeaders() throws Exception {
        String name = "pump\"\\\nname";
        String id = mockEntity(name, Map.of("keep", "yes"));
        GraphApiClient.Entity entity = client.findEntity("g1", name).orElseThrow();
        assertEquals("yes", entity.attributes().get("keep"));
        assertEquals(id, entity.id());
        assertEquals("/internal/v1/graphs/g1/entities/" + id, detailPath.get());
        assertEquals("pump info", entity.description());
        assertTrue(request.get().path("query").asText().contains(json.writeValueAsString(name)));
        assertTrue(request.get().path("query").asText().contains("LIMIT 2"));
        assertEquals("sparql", request.get().path("language").asText());
        assertEquals("Bearer test-service-token", auth.get());
        assertEquals("scene-a", scene.get());
    }

    @Test
    void deviceLookupMatchesExactRdfPropertiesAndChecksDetail() throws Exception {
        String key = "sensor.03+test";
        for (String property : List.of("deviceKey", "deviceCode")) {
            mockEntity("pump", Map.of(property, key));
            assertEquals("pump", client.findEntityByDeviceKey("g1", key).orElseThrow().name());
            String query = request.get().path("query").asText();
            assertTrue(query.contains("prop_" + property + "> " + json.writeValueAsString(key)));
            assertFalse(query.contains("property/"));
            assertFalse(query.contains("REGEX") || query.contains("properties_json"));
            assertThrows(BusinessException.class, () -> client.findEntityByDeviceKey("g1", "another"));
            assertFalse(request.get().path("query").asText().contains("property/"));
        }
    }

    @Test
    void onlyEmptyDeviceLookupFallsBackToLegacyPredicates() throws Exception {
        String key = "sensor\"03";
        for (String property : List.of("deviceKey", "deviceCode")) {
            mockEntity("old pump", Map.of(property, key));
            firstQueryResponse.set("{\"code\":0,\"data\":{\"rows\":[]}}");
            assertEquals("old pump", client.findEntityByDeviceKey("g1", key).orElseThrow().name());
            String query = request.get().path("query").asText();
            assertTrue(query.contains("property/" + property + "> " + json.writeValueAsString(key)));
            firstQueryResponse.set("{\"code\":0,\"data\":{\"rows\":[{},{}]}}");
            assertThrows(BusinessException.class, () -> client.findEntityByDeviceKey("g1", key));
        }
    }

    @Test
    void incompleteOrMismatchedDetailCannotBeUsedForUpdate() throws Exception {
        mockEntity("pump", Map.of());
        detail.set("{\"code\":0,\"data\":{\"id\":\"wrong\"}}");
        assertThrows(BusinessException.class, () -> client.findEntity("g1", "pump"));
    }

    @Test
    void omitsAuthorizationHeaderWhenServiceAuthIsDisabled() throws Exception {
        response.set(json.writeValueAsString(Map.of("code", 0, "data", Map.of("truncated", false, "rows", List.of()))));
        GraphApiProperties p = new GraphApiProperties();
        p.setEndpoint("http://127.0.0.1:" + server.getAddress().getPort() + "/internal/v1");
        p.setSceneIds("scene-a");
        RetryPolicyProperties retry = new RetryPolicyProperties();
        retry.setBackoffSeconds(List.of());
        GraphApiClient noAuth = new GraphApiClient(p, json, new GrpcRetryExecutor(retry));
        assertTrue(noAuth.findEntity("g1", "pump").isEmpty());
        assertNull(auth.get());
        assertEquals("scene-a", scene.get());
    }

    @Test
    void toleratesTuGraphSyncFailureAfterRdfRevisionIsSaved() {
        response.set("{\"code\":2000007,\"msg\":\"RDF 修订已保存，但 TuGraph 增量同步失败，可使用‘重新同步’恢复\",\"data\":null}");
        assertDoesNotThrow(() -> client.updateAttributes("g1",
                new GraphApiClient.Entity("device-id", "pump", "Equipment", "", Map.of("ratedPower", "500kW")),
                Map.of("OT", "")));
        response.set("{\"code\":2000007,\"msg\":\"TuGraph unavailable\",\"data\":null}");
        assertThrows(DownstreamUnavailableException.class, () -> client.findEntity("g1", "pump"));
    }

    @Test
    void http200WithBusinessFailureIsNotSuccess() {
        response.set("{\"code\":2000004,\"msg\":\"wrong state\",\"data\":null}");
        assertThrows(BusinessException.class, () -> client.findEntity("g1", "pump"));
    }

    @Test
    void ambiguousOrTruncatedLookupIsRejected() {
        response.set("{\"code\":0,\"data\":{\"rows\":[{},{}],\"truncated\":false}}");
        assertThrows(BusinessException.class, () -> client.findEntity("g1", "pump"));
        response.set("{\"code\":0,\"data\":{\"rows\":[],\"truncated\":true}}");
        assertThrows(BusinessException.class, () -> client.findEntity("g1", "pump"));
    }

    @Test
    void updatingAttributesMergesRatherThanDropsExistingFields() {
        response.set("{\"code\":0,\"data\":{}}");
        client.updateAttributes("g1", new GraphApiClient.Entity("device-id", "pump", "Equipment", "keep description",
                Map.of("ratedPower", "500kW", "temperature", "12")), Map.of("temperature", "13"));
        assertEquals("500kW", request.get().path("attributes").path("ratedPower").asText());
        assertEquals("13", request.get().path("attributes").path("temperature").asText());
        assertEquals("keep description", request.get().path("description").asText());
    }

    @Test
    void partialBatchAndDependencyErrorAreNotSuccess() {
        response.set("{\"code\":0,\"data\":{\"failedCount\":1,\"notProcessedCount\":0,\"results\":[]}}");
        assertThrows(BusinessException.class, () -> client.link("g1", List.of(GraphApiClient.relation("a", "b", "has_timeseries"))));
        response.set("{\"code\":2000007,\"data\":null}");
        assertThrows(DownstreamUnavailableException.class, () -> client.findEntity("g1", "pump"));
    }

    @Test
    void responseTimeoutBecomesDownstreamUnavailable() {
        delay.set(200);
        response.set("{\"code\":0,\"data\":{\"rows\":[]}}");
        GraphApiProperties p = new GraphApiProperties();
        p.setEndpoint("http://127.0.0.1:" + server.getAddress().getPort() + "/internal/v1");
        p.setBearerToken("test-service-token"); p.setSceneIds("scene-a"); p.setTimeoutMillis(25);
        RetryPolicyProperties retry = new RetryPolicyProperties(); retry.setBackoffSeconds(List.of());
        GraphApiClient timed = new GraphApiClient(p, json, new GrpcRetryExecutor(retry));
        assertThrows(DownstreamUnavailableException.class, () -> timed.findEntity("g1", "pump"));
    }
}
