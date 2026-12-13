package com.sfkg.timeseries;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import org.junit.jupiter.api.Test;

import com.sfkg.timeseries.cache.TimeseriesMemoryCache;
import com.sfkg.timeseries.entity.ConstraintRuleSetInstance;
import com.sfkg.timeseries.entity.TimeseriesCategory;
import com.sfkg.timeseries.entity.TimeseriesConstraint;
import com.sfkg.timeseries.entity.TimeseriesForecastTask;
import com.sfkg.timeseries.entity.TimeseriesInstanceConfig;
import com.sfkg.timeseries.grpc.SemanticContext;
import com.sfkg.timeseries.service.TimeseriesConstraintExpansionResolver;
import com.sfkg.timeseries.service.TimeseriesRelationExpansionResolver;
import com.sfkg.timeseries.service.TimeseriesTaskContextResolver;

class TimeseriesTaskContextResolverTests {

    @Test
    void forecastContextUsesExpandedConstraintIds() {
        TimeseriesMemoryCache cache = new TimeseriesMemoryCache();
        cache.putCategory(category("OT"));
        cache.putInstanceConfig(instance("ETTh1_OT", "OT", "device-1"));
        cache.putInstanceConfig(instance("ETTh2_OT", "OT", "device-2"));
        cache.putConstraint(categoryConstraint());

        TimeseriesConstraintExpansionResolver expansionResolver =
                new TimeseriesConstraintExpansionResolver(cache);
        TimeseriesTaskContextResolver contextResolver =
                new TimeseriesTaskContextResolver(cache, expansionResolver,
                        new TimeseriesRelationExpansionResolver(cache));

        TimeseriesForecastTask task = new TimeseriesForecastTask();
        task.setForecastObjects(List.of("ETTh1_OT"));

        SemanticContext context = contextResolver.resolveForecastContext(task);

        assertTrue(context.getConstraintIdsList().contains("c-temp-range_ETTh1_OT"));
        assertFalse(context.getConstraintIdsList().contains("c-temp-range"));
        assertFalse(context.getConstraintIdsList().contains("c-temp-range_ETTh2_OT"));
        assertTrue(context.getRuleSetInstancesList().stream().anyMatch(ref ->
                "temperature-rules".equals(ref.getRuleSetId())
                        && "device-1".equals(ref.getRuleInstanceId())));
        assertFalse(context.getRuleSetInstancesList().stream().anyMatch(ref ->
                "device-2".equals(ref.getRuleInstanceId())));
    }

    @Test
    void forecastContextSelectsRuleSetDirectly() {
        TimeseriesMemoryCache cache = new TimeseriesMemoryCache();
        cache.putCategory(category("OT"));
        cache.putInstanceConfig(instance("ETTh1_OT", "OT", "device-1"));
        cache.putInstanceConfig(instance("ETTh2_OT", "OT", "device-2"));
        cache.putConstraint(categoryConstraint());

        TimeseriesConstraintExpansionResolver expansionResolver =
                new TimeseriesConstraintExpansionResolver(cache);
        TimeseriesTaskContextResolver contextResolver =
                new TimeseriesTaskContextResolver(cache, expansionResolver,
                        new TimeseriesRelationExpansionResolver(cache));

        TimeseriesForecastTask task = new TimeseriesForecastTask();
        task.setForecastObjects(List.of("ETTh1_OT"));
        ConstraintRuleSetInstance selected = new ConstraintRuleSetInstance();
        selected.setRuleSetId("temperature-rules");
        selected.setRuleInstanceId("device-1");
        task.setRuleSetInstances(List.of(selected));

        SemanticContext context = contextResolver.resolveForecastContext(task);

        assertTrue(context.getRuleSetInstancesList().stream().anyMatch(ref ->
                "temperature-rules".equals(ref.getRuleSetId())
                        && "device-1".equals(ref.getRuleInstanceId())));
        // 旧通道仍按任务上下文展开，只包含任务涉及的序列
        assertTrue(context.getConstraintIdsList().contains("c-temp-range_ETTh1_OT"));
        assertFalse(context.getConstraintIdsList().contains("c-temp-range_ETTh2_OT"));
    }

    private TimeseriesCategory category(String categoryId) {
        TimeseriesCategory category = new TimeseriesCategory();
        category.setCategoryId(categoryId);
        category.setCategoryName(categoryId);
        category.setConfirmStatus("CONFIRMED");
        return category;
    }

    private TimeseriesInstanceConfig instance(String sequenceId, String categoryId, String deviceInstanceId) {
        TimeseriesInstanceConfig instance = new TimeseriesInstanceConfig();
        instance.setSequenceId(sequenceId);
        instance.setInstanceName(sequenceId);
        instance.setCategoryId(categoryId);
        instance.setDeviceInstanceId(deviceInstanceId);
        instance.setDataType("NUMERIC");
        return instance;
    }

    private TimeseriesConstraint categoryConstraint() {
        TimeseriesConstraint constraint = new TimeseriesConstraint();
        constraint.setConstraintId("c-temp-range");
        constraint.setRuleSetId("temperature-rules");
        constraint.setRuleInstanceId("device-1");
        constraint.setConstraintName("temperature range");
        constraint.setVariableMapping(Map.of("x", "OT"));
        constraint.setConstraintExpression("x <= 100");
        constraint.setLowerBound(0.0);
        constraint.setUpperBound(100.0);
        constraint.setEffectiveStatus("ENABLE");
        constraint.setConfirmStatus("CONFIRMED");
        return constraint;
    }
}
