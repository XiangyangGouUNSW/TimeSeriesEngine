package com.sfkg.timeseries;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

import org.junit.jupiter.api.AfterEach;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import static org.mockito.Mockito.mock;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sfkg.timeseries.cache.TimeseriesCacheManager;
import com.sfkg.timeseries.cache.TimeseriesMemoryCache;
import com.sfkg.timeseries.client.AnomalyGrpcClient;
import com.sfkg.timeseries.client.ForecastGrpcClient;
import com.sfkg.timeseries.client.GrpcRetryExecutor;
import com.sfkg.timeseries.client.GrpcChannelRegistry;
import com.sfkg.timeseries.client.TimeseriesCoreGrpcClient;
import com.sfkg.timeseries.config.RetryPolicyProperties;
import com.sfkg.timeseries.common.BusinessException;
import com.sfkg.timeseries.config.GrpcClientProperties;
import com.sfkg.timeseries.dto.ConstraintBatchSaveRequest;
import com.sfkg.timeseries.dto.ConstraintSaveRequest;
import com.sfkg.timeseries.entity.TimeseriesCategory;
import com.sfkg.timeseries.entity.TimeseriesConstraint;
import com.sfkg.timeseries.entity.TimeseriesInstanceConfig;
import com.sfkg.timeseries.grpc.ConstraintAggregation;
import com.sfkg.timeseries.grpc.ConstraintRule;
import com.sfkg.timeseries.grpc.OperationCode;
import com.sfkg.timeseries.grpc.OperationResult;
import com.sfkg.timeseries.grpc.RuntimeConstraintConfig;
import com.sfkg.timeseries.grpc.SyncConfigResponse;
import com.sfkg.timeseries.grpc.SyncConstraintsRequest;
import com.sfkg.timeseries.grpc.TimeseriesCoreServiceGrpc;
import com.sfkg.timeseries.mapper.TimeseriesCategoryMapper;
import com.sfkg.timeseries.mapper.TimeseriesConstraintMapper;
import com.sfkg.timeseries.mapper.TimeseriesRelationMapper;
import com.sfkg.timeseries.service.TimeseriesConstraintExpansionResolver;
import com.sfkg.timeseries.service.TimeseriesRelationExpansionResolver;
import com.sfkg.timeseries.service.TimeseriesTaskContextResolver;
import com.sfkg.timeseries.service.impl.TimeseriesSemanticServiceImpl;

import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;

/**
 * 具名多规则批量创建验证：
 * <ul>
 *   <li>类别映射在保存时物化为每设备一条实例级约束，整批只发一次 Core syncConstraints；</li>
 *   <li>物化时 ruleInstanceId 按设备隔离，同 orGroupId 跨设备不合并；</li>
 *   <li>聚合方式（AVERAGE/MAXIMUM/MINIMUM/SAMPLE）透传为 proto 枚举；</li>
 *   <li>普通单条约束的 or_group_id 为空；</li>
 *   <li>批量校验失败时整批不落库、不发出任何 Core 请求。</li>
 * </ul>
 */
class ConstraintOrGroupLargeScaleTests {

    private static final String P1 = "project-ett";

    private TimeseriesMemoryCache cache;
    private TimeseriesSemanticServiceImpl service;
    private FakeCoreService coreFake;
    private Server coreServer;
    private TestChannelRegistry channelRegistry;

    @BeforeEach
    void setUp() throws IOException {
        cache = new TimeseriesMemoryCache();
        TimeseriesConstraintExpansionResolver expansionResolver =
                new TimeseriesConstraintExpansionResolver(cache);
        TimeseriesRelationExpansionResolver relationExpansionResolver =
                new TimeseriesRelationExpansionResolver(cache);
        TimeseriesTaskContextResolver contextResolver =
                new TimeseriesTaskContextResolver(cache, expansionResolver,
                        relationExpansionResolver);

        GrpcClientProperties properties = new GrpcClientProperties();
        String coreName = "core-" + UUID.randomUUID();
        properties.setCoreAddress(coreName);

        coreFake = new FakeCoreService();
        coreServer = InProcessServerBuilder.forName(coreName).directExecutor()
                .addService(coreFake).build().start();
        channelRegistry = new TestChannelRegistry();

        RetryPolicyProperties retryProperties = new RetryPolicyProperties();
        retryProperties.setBackoffSeconds(List.of());
        GrpcRetryExecutor retryExecutor = new GrpcRetryExecutor(retryProperties);
        TimeseriesCoreGrpcClient coreClient = new TimeseriesCoreGrpcClient(
                properties, new ObjectMapper(), cache, channelRegistry, expansionResolver,
                relationExpansionResolver, retryExecutor, retryProperties);
        AnomalyGrpcClient anomalyClient = new AnomalyGrpcClient(
                properties, contextResolver, channelRegistry, retryExecutor, retryProperties);
        ForecastGrpcClient forecastClient = new ForecastGrpcClient(
                properties, contextResolver, channelRegistry, retryExecutor, retryProperties);

        service = new TimeseriesSemanticServiceImpl(
                mock(TimeseriesCategoryMapper.class),
                mock(TimeseriesConstraintMapper.class),
                mock(TimeseriesRelationMapper.class),
                cache, mock(TimeseriesCacheManager.class),
                coreClient, anomalyClient, forecastClient, expansionResolver, contextResolver);
    }

    @AfterEach
    void tearDown() {
        if (coreServer != null) coreServer.shutdownNow();
        if (channelRegistry != null) channelRegistry.shutdown();
    }

    // ── 1. 具名批量 + 类别映射：保存时物化为每设备一条实例级约束 ──

    @Test
    void namedBatchMaterializesCategoryMembersPerDevice() {
        int deviceCount = 3;
        buildWorld(P1, deviceCount, List.of("OT"));

        ConstraintBatchSaveRequest batch = new ConstraintBatchSaveRequest();
        batch.setProjectId(P1);
        batch.setRuleSetId("temperature-check");
        ConstraintSaveRequest member = memberRequest("band-low", "x < 10", null, 10.0, "SAMPLE");
        member.setOrGroupId("band");
        batch.setConstraints(List.of(member));

        List<String> ids = service.createConstraintBatch(batch);

        assertEquals(deviceCount, ids.size(), "类别成员应物化为每设备一条约束");
        for (int d = 1; d <= deviceCount; d++) {
            String deviceId = P1 + "-device-" + d;
            String seq = seqId(P1, String.valueOf(d), "OT");
            String id = "band-low_" + seq;
            assertTrue(ids.contains(id), "应产生实例级约束 ID: " + id);
            TimeseriesConstraint stored = cache.getConstraint(P1, id).orElseThrow();
            assertEquals(Map.of("x", seq), stored.getVariableMapping(),
                    "物化后映射应为具体序列");
            assertEquals("temperature-check", stored.getRuleSetId());
            assertEquals(deviceId, stored.getRuleInstanceId(),
                    "ruleInstanceId 应由服务端按设备自动生成");
            assertEquals("band", stored.getOrGroupId(), "orGroupId 原样保留");
            assertTrue(stored.getConstraintName().contains(deviceId), "名称应标注设备");
        }

        assertEquals(1, coreFake.constraintRequests.size(), "整批只发一次 Core 请求");
        SyncConstraintsRequest req = coreFake.constraintRequests.get(0);
        assertEquals(deviceCount, req.getItemsCount());
        for (RuntimeConstraintConfig item : req.getItemsList()) {
            assertTrue(item.getEnabled());
            ConstraintRule rule = item.getRule();
            assertEquals("band", rule.getOrGroupId(), "具名模式 orGroupId 不追加后缀");
            assertTrue(rule.getConstraintId().startsWith("band-low_"),
                    "constraint_id 应已带序列后缀: " + rule.getConstraintId());
            assertEquals(1, rule.getVariableMappingMap().size());
            assertTrue(rule.getVariableMappingMap().get("x").startsWith(P1));
        }
    }

    // ── 2. 同一 orGroupId 跨设备不合并：ruleInstanceId 按设备隔离 ──

    @Test
    void sameOrGroupAcrossDevicesIsolatedByRuleInstanceId() {
        buildWorld(P1, 3, List.of("OT"));

        ConstraintBatchSaveRequest batch = new ConstraintBatchSaveRequest();
        batch.setProjectId(P1);
        batch.setRuleSetId("ot-band");
        ConstraintSaveRequest a = memberRequest("ot-below-10", "x < 10", null, 10.0, "SAMPLE");
        ConstraintSaveRequest b = memberRequest("ot-above-40", "x > 40", 40.0, null, "SAMPLE");
        a.setOrGroupId("band");
        b.setOrGroupId("band");
        batch.setConstraints(List.of(a, b));
        service.createConstraintBatch(batch);

        assertEquals(1, coreFake.constraintRequests.size());
        SyncConstraintsRequest req = coreFake.constraintRequests.get(0);
        assertEquals(6, req.getItemsCount(), "2 成员 × 3 设备 = 6 条规则");

        Map<String, List<ConstraintRule>> byInstance = new LinkedHashMap<>();
        for (RuntimeConstraintConfig item : req.getItemsList()) {
            byInstance.computeIfAbsent(item.getRule().getRuleInstanceId(), k -> new ArrayList<>())
                    .add(item.getRule());
        }
        assertEquals(3, byInstance.size(), "每个设备一个独立规则实例");
        for (List<ConstraintRule> rules : byInstance.values()) {
            assertEquals(2, rules.size(), "同一实例应包含全部组成员");
            Set<String> seqs = rules.stream()
                    .map(rule -> rule.getVariableMappingMap().get("x"))
                    .collect(Collectors.toSet());
            assertEquals(1, seqs.size(), "同一实例内成员必须映射到同一序列");
            for (ConstraintRule rule : rules) {
                assertEquals("band", rule.getOrGroupId());
            }
        }
    }

    @Test
    void namedCombinationSendsOrMembersAndStandaloneMemberTogether() {
        buildWorld(P1, 1, List.of("OT"));
        ConstraintBatchSaveRequest batch = new ConstraintBatchSaveRequest();
        batch.setProjectId(P1);
        batch.setRuleSetId("temperature-check");
        ConstraintSaveRequest a = memberRequest("a", "x < 5", null, 5.0, "SAMPLE");
        ConstraintSaveRequest b = memberRequest("b", "x > 9", 9.0, null, "SAMPLE");
        ConstraintSaveRequest c = memberRequest("c", "x < 20", null, 20.0, "SAMPLE");
        a.setOrGroupId("alternatives");
        b.setOrGroupId("alternatives");
        batch.setConstraints(List.of(a, b, c));

        service.createConstraintBatch(batch);

        assertEquals(1, coreFake.constraintRequests.size());
        var rules = coreFake.constraintRequests.get(0).getItemsList().stream()
                .map(RuntimeConstraintConfig::getRule).toList();
        assertEquals(3, rules.size());
        for (ConstraintRule rule : rules) {
            assertEquals("temperature-check", rule.getRuleSetId());
            assertEquals(P1 + "-device-1", rule.getRuleInstanceId(),
                    "ruleInstanceId 由服务端按设备自动生成");
        }
        assertEquals(List.of("alternatives", "alternatives", ""),
                rules.stream().map(ConstraintRule::getOrGroupId).toList());
    }

    // ── 3. 聚合方式透传 ──

    @Test
    void aggregationValuesPassThroughToCoreAsProtoEnums() {
        buildWorld(P1, 1, List.of("OT"));

        ConstraintBatchSaveRequest batch = new ConstraintBatchSaveRequest();
        batch.setProjectId(P1);
        batch.setRuleSetId("agg-rule");
        List<ConstraintSaveRequest> members = new ArrayList<>();
        members.add(memberRequest("agg-sample", "x < 5", null, 5.0, "SAMPLE"));
        members.add(memberRequest("agg-avg", "x < 6", null, 6.0, "AVERAGE"));
        members.add(memberRequest("agg-max", "x < 7", null, 7.0, "MAXIMUM"));
        members.add(memberRequest("agg-min", "x < 8", null, 8.0, "MINIMUM"));
        for (String kind : List.of("COUNT", "RATE", "LATEST")) {
            var member = memberRequest("agg-" + kind, "x < 9", null, 9.0, kind);
            member.getTerms().get(0).setWindowMs(2500L);
            members.add(member);
        }
        members.add(memberRequest("agg-blank", "x < 9", null, 9.0, null));
        batch.setConstraints(members);
        service.createConstraintBatch(batch);

        assertEquals(1, coreFake.constraintRequests.size());
        Map<String, ConstraintAggregation> byId = new HashMap<>();
        for (RuntimeConstraintConfig item : coreFake.constraintRequests.get(0).getItemsList()) {
            var term = item.getRule().getTerms(0);
            if (term.getAggregationValue() >= 4) assertEquals(2500L, term.getWindowMs());
            byId.put(item.getRule().getConstraintId(),
                    item.getRule().getTerms(0).getAggregation());
        }
        assertAggregation(byId, "agg-sample_", ConstraintAggregation.CONSTRAINT_AGGREGATION_SAMPLE);
        assertAggregation(byId, "agg-avg_", ConstraintAggregation.CONSTRAINT_AGGREGATION_AVERAGE);
        assertAggregation(byId, "agg-max_", ConstraintAggregation.CONSTRAINT_AGGREGATION_MAXIMUM);
        assertAggregation(byId, "agg-min_", ConstraintAggregation.CONSTRAINT_AGGREGATION_MINIMUM);
        assertAggregation(byId, "agg-COUNT_", ConstraintAggregation.CONSTRAINT_AGGREGATION_COUNT);
        assertAggregation(byId, "agg-RATE_", ConstraintAggregation.CONSTRAINT_AGGREGATION_RATE);
        assertAggregation(byId, "agg-LATEST_", ConstraintAggregation.CONSTRAINT_AGGREGATION_LATEST);
        // 空聚合回退 SAMPLE
        assertAggregation(byId, "agg-blank_", ConstraintAggregation.CONSTRAINT_AGGREGATION_SAMPLE);
    }

    // ── 4. 普通单条约束：or_group_id 为空 ──

    @Test
    void regularSingleConstraintCarriesEmptyOrGroupId() {
        buildWorld(P1, 1, List.of("OT"));

        ConstraintSaveRequest single = memberRequest("plain-c", "x < 20", null, 20.0, "SAMPLE");
        service.createConstraint(single);

        assertEquals(1, coreFake.constraintRequests.size());
        ConstraintRule rule = coreFake.constraintRequests.get(0).getItems(0).getRule();
        assertTrue(rule.getOrGroupId().isEmpty(), "普通约束的 or_group_id 应为空");
    }

    // ── 5. 批量校验失败：整批不落库、不发 Core 请求 ──

    @Test
    void batchValidationFailuresRejectWholeBatchWithoutCoreRequests() {
        buildWorld(P1, 1, List.of("OT"));

        // 缺 ruleSetId
        ConstraintBatchSaveRequest noRuleSet = new ConstraintBatchSaveRequest();
        noRuleSet.setProjectId(P1);
        noRuleSet.setConstraints(List.of(memberRequest("m1", "x < 5", null, 5.0, "SAMPLE")));
        BusinessException missingRuleSet = assertThrows(BusinessException.class,
                () -> service.createConstraintBatch(noRuleSet));
        assertTrue(missingRuleSet.getMessage().contains("ruleSetId must not be empty"));

        // 批内重复约束 ID
        ConstraintBatchSaveRequest dup = new ConstraintBatchSaveRequest();
        dup.setProjectId(P1);
        dup.setRuleSetId("dup-rule");
        dup.setConstraints(List.of(
                memberRequest("dup-id", "x < 5", null, 5.0, "SAMPLE"),
                memberRequest("dup-id", "x > 6", 6.0, null, "SAMPLE")));
        assertThrows(BusinessException.class, () -> service.createConstraintBatch(dup));

        // 与存量约束 ID 冲突
        service.createConstraint(memberRequest("existing-c", "x < 20", null, 20.0, "SAMPLE"));
        int coreRequestsAfterSingle = coreFake.constraintRequests.size();
        ConstraintBatchSaveRequest conflict = new ConstraintBatchSaveRequest();
        conflict.setProjectId(P1);
        conflict.setRuleSetId("conflict-rule");
        conflict.setConstraints(List.of(
                memberRequest("existing-c", "x < 5", null, 5.0, "SAMPLE"),
                memberRequest("new-c", "x > 6", 6.0, null, "SAMPLE")));
        assertThrows(BusinessException.class, () -> service.createConstraintBatch(conflict));

        // 以上失败批次均未产生新的 Core 请求
        assertEquals(coreRequestsAfterSingle, coreFake.constraintRequests.size(),
                "校验失败的批次不应发出 Core syncConstraints");
        // 冲突批次中未被冲突的成员也不应落库
        assertFalse(cache.getConstraint(P1, "new-c").isPresent(),
                "校验失败时批内其他成员也不应写入");
    }

    // ── 6. 单实例成员的 ruleInstanceId 也由服务端自动生成 ──

    @Test
    void namedCombinationFillsRuleInstanceIdAutomatically() {
        buildWorld(P1, 1, List.of("OT"));

        ConstraintBatchSaveRequest batch = new ConstraintBatchSaveRequest();
        batch.setProjectId(P1);
        batch.setRuleSetId("auto-instance-rule");
        batch.setConstraints(List.of(memberRequest("inst-a", "x < 5", null, 5.0, "SAMPLE")));
        service.createConstraintBatch(batch);

        TimeseriesConstraint stored = cache.getConstraint(P1, "inst-a").orElseThrow();
        assertEquals(P1 + "-device-1", stored.getRuleInstanceId(),
                "单实例成员也应自动写入设备标识");
        assertEquals(1, coreFake.constraintRequests.size());
        assertEquals(P1 + "-device-1",
                coreFake.constraintRequests.get(0).getItems(0).getRule().getRuleInstanceId());
    }

    // ── helpers ──────────────────────────────────────────────────────

    private static String seqId(String projectId, String device, String category) {
        return projectId + "_d" + device + "_" + category;
    }

    private void buildWorld(String projectId, int deviceCount, List<String> categories) {
        for (String cat : categories) {
            TimeseriesCategory c = new TimeseriesCategory();
            c.setProjectId(projectId);
            c.setCategoryId(cat);
            c.setCategoryName(cat);
            c.setConfirmStatus("CONFIRMED");
            cache.putCategory(c);
        }
        for (int d = 1; d <= deviceCount; d++) {
            String deviceId = projectId + "-device-" + d;
            for (String cat : categories) {
                TimeseriesInstanceConfig inst = new TimeseriesInstanceConfig();
                inst.setProjectId(projectId);
                inst.setSequenceId(seqId(projectId, String.valueOf(d), cat));
                inst.setInstanceName(seqId(projectId, String.valueOf(d), cat));
                inst.setCategoryId(cat);
                inst.setDeviceInstanceId(deviceId);
                inst.setDataType("NUMERIC");
                cache.putInstanceConfig(inst);
            }
        }
    }

    @Test
    void preservesTreeAndRollsBackFailedGroupReplacementBeforeDeletion() throws Exception {
        buildWorld(P1, 1, List.of("OT"));
        var json = new tools.jackson.databind.ObjectMapper();
        var batch = new ConstraintBatchSaveRequest();
        batch.setProjectId(P1);
        batch.setRangeMode("ABNORMAL");
        batch.setRuleSetId("abnormal");
        batch.setDurationMs(30_000L);
        batch.setAlarmMode("COOLDOWN");
        batch.setCooldownMs(60_000L);
        batch.setEventLevel("HIGH");
        batch.setCondition("满负荷");
        var a = memberRequest("alarm-a", "x > 50", 50.0, null, "SAMPLE");
        a.setLowerInclusive(false);
        a.setKind("THRESHOLD");
        var b = memberRequest("alarm-b", "x < 100", null, 100.0, "SAMPLE");
        batch.setConstraints(List.of(a, b));
        var original = json.readTree("""
                {"func":"And","args":["alarm-a",{"func":"Not","args":["alarm-b"]}]}
                """);
        batch.setConditionTree(original);
        assertEquals(List.of("alarm-a", "alarm-b"), service.createConstraintBatch(batch));
        var query = new com.sfkg.timeseries.dto.ConstraintQueryRequest();
        query.setProjectId(P1);
        query.setRuleSetId("abnormal");
        var group = service.listConstraintGroups(query).get(0);
        assertEquals(original, group.getConditionTree());
        assertEquals(30_000L, group.getDurationMs());
        assertEquals(false, group.getConstraints().get(0).getLowerInclusive());
        var sent = coreFake.constraintRequests.get(0).getItems(0).getRule();
        assertEquals(List.of("id:alarm-a", "id:alarm-b", "Not", "And"), sent.getAbnormalPostfixList());

        var c = memberRequest("alarm-c", "x < 20", null, 20.0, "SAMPLE");
        batch.setConstraints(List.of(a, c));
        batch.setRuleInstanceId(group.getRuleInstanceId());
        var replacement = json.readTree("""
                {"func":"Or","args":["alarm-a","alarm-c"]}
                """);
        batch.setConditionTree(replacement);
        coreFake.reject = true;
        assertThrows(BusinessException.class, () -> service.replaceConstraintGroup(batch));
        assertEquals(original, service.listConstraintGroups(query).get(0).getConditionTree());
        assertTrue(cache.getConstraint(P1, "alarm-b").isPresent());

        coreFake.reject = false;
        service.replaceConstraintGroup(batch);
        assertEquals(replacement, service.listConstraintGroups(query).get(0).getConditionTree());
        assertFalse(cache.getConstraint(P1, "alarm-b").isPresent());
        assertThrows(BusinessException.class, () -> service.deleteConstraint(P1, "alarm-a"));
        service.deleteConstraintGroup(P1, "abnormal", group.getRuleInstanceId());
        assertTrue(service.listConstraintGroups(query).isEmpty());
        var deletion = coreFake.constraintRequests.get(coreFake.constraintRequests.size() - 1);
        assertEquals(0, deletion.getItemsCount());
        assertEquals(2, deletion.getRemoveIdsCount());
    }

    @Test
    void retriesPersistentRollbackAfterLostAcknowledgement(@org.junit.jupiter.api.io.TempDir java.nio.file.Path directory)
            throws Exception {
        var journalField = TimeseriesSemanticServiceImpl.class.getDeclaredField("switchJournal");
        journalField.setAccessible(true);
        var journal = new com.sfkg.timeseries.mapper.ConstraintSwitchJournal(directory.toString());
        journalField.set(service, journal);
        buildWorld(P1, 1, List.of("OT"));
        var member = memberRequest("uncertain", "x > 50", 50.0, null, "SAMPLE");
        member.setRangeMode("ABNORMAL");
        coreFake.dropReplies = true;
        assertThrows(RuntimeException.class, () -> service.createConstraint(member));
        var reopened = new com.sfkg.timeseries.mapper.ConstraintSwitchJournal(directory.toString());
        assertEquals("uncertain", reopened.pending().next().get(0).getConstraintId());
        assertFalse(cache.getConstraint(P1, "uncertain").isPresent());

        journalField.set(service, reopened);
        coreFake.dropReplies = false;
        service.retryConstraintSwitch();
        assertEquals(null, reopened.pending());
        var restore = coreFake.constraintRequests.get(coreFake.constraintRequests.size() - 1);
        assertTrue(restore.getRemoveIds(0).startsWith("uncertain"));
        assertEquals(0, restore.getItemsCount());
        assertEquals(coreFake.constraintRequests.get(0).getSwitchRevision() + 1, restore.getSwitchRevision());
    }

    private ConstraintSaveRequest memberRequest(String constraintId, String expression,
            Double lowerBound, Double upperBound, String aggregation) {
        ConstraintSaveRequest request = new ConstraintSaveRequest();
        request.setProjectId(P1);
        request.setConstraintId(constraintId);
        request.setConstraintName(constraintId);
        request.setVariableMapping(Map.of("x", "OT"));
        request.setConstraintExpression(expression);
        request.setLowerBound(lowerBound);
        request.setUpperBound(upperBound);
        request.setEffectiveStatus("ENABLE");
        request.setConfirmStatus("CONFIRMED");
        ConstraintSaveRequest.ConstraintTermDTO term = new ConstraintSaveRequest.ConstraintTermDTO();
        term.setVariable("x");
        term.setCoefficient(1.0);
        term.setSampleOffset(0L);
        term.setAggregation(aggregation);
        request.setTerms(List.of(term));
        return request;
    }

    private void assertAggregation(Map<String, ConstraintAggregation> byId,
            String idPrefix, ConstraintAggregation expected) {
        long matched = byId.entrySet().stream()
                .filter(entry -> entry.getKey().startsWith(idPrefix))
                .count();
        assertEquals(1, matched, "应恰好一条规则的 ID 以 " + idPrefix + " 开头");
        byId.entrySet().stream()
                .filter(entry -> entry.getKey().startsWith(idPrefix))
                .forEach(entry -> assertEquals(expected, entry.getValue(),
                        "聚合方式透传错误: " + entry.getKey()));
    }

    // ── in-process fakes ─────────────────────────────────────────────

    private static class FakeCoreService extends TimeseriesCoreServiceGrpc.TimeseriesCoreServiceImplBase {
        boolean reject;
        boolean dropReplies;
        final List<SyncConstraintsRequest> constraintRequests = new ArrayList<>();

        @Override
        public void syncConstraints(SyncConstraintsRequest request, StreamObserver<SyncConfigResponse> responseObserver) {
            constraintRequests.add(request);
            if (dropReplies) {
                responseObserver.onError(io.grpc.Status.DEADLINE_EXCEEDED.asRuntimeException());
                return;
            }
            responseObserver.onNext(SyncConfigResponse.newBuilder()
                    .setOperation(OperationResult.newBuilder()
                            .setCode(reject ? OperationCode.OPERATION_CODE_INVALID_ARGUMENT : OperationCode.OPERATION_CODE_OK)
                            .setSuccessCount(request.getItemsCount())
                            .setMessage("ok"))
                    .build());
            responseObserver.onCompleted();
        }
    }

    /** 将逻辑地址直接映射为同名的 in-process 服务名。 */
    private static class TestChannelRegistry extends GrpcChannelRegistry {
        private final Map<String, ManagedChannel> channels = new ConcurrentHashMap<>();

        @Override
        public ManagedChannel getChannel(String address) {
            return channels.computeIfAbsent(address,
                    name -> InProcessChannelBuilder.forName(name).directExecutor().build());
        }

        @Override
        public void shutdown() {
            channels.values().forEach(ManagedChannel::shutdownNow);
            channels.clear();
        }
    }
}
