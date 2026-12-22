package com.sfkg.timeseries.common;

import com.sfkg.timeseries.entity.TimeseriesAnomalyResult;
import com.sfkg.timeseries.entity.TimeseriesAnomalyTask;
import com.sfkg.timeseries.entity.TimeseriesCategory;
import com.sfkg.timeseries.entity.TimeseriesConstraint;
import com.sfkg.timeseries.entity.TimeseriesDataPoint;
import com.sfkg.timeseries.entity.TimeseriesEvent;
import com.sfkg.timeseries.entity.TimeseriesForecastResult;
import com.sfkg.timeseries.entity.TimeseriesForecastTask;
import com.sfkg.timeseries.entity.TimeseriesInstanceConfig;
import com.sfkg.timeseries.entity.TimeseriesProject;
import com.sfkg.timeseries.entity.TimeseriesRelation;
import com.sfkg.timeseries.vo.AnomalyResultVO;
import com.sfkg.timeseries.vo.AnomalyTaskVO;
import com.sfkg.timeseries.vo.CategoryVO;
import com.sfkg.timeseries.vo.ConstraintVO;
import com.sfkg.timeseries.vo.EventListVO;
import com.sfkg.timeseries.vo.ForecastResultVO;
import com.sfkg.timeseries.vo.ForecastTaskVO;
import com.sfkg.timeseries.vo.InstanceConfigVO;
import com.sfkg.timeseries.vo.RelationVO;
import java.util.List;

/** Normalizes persisted and response entities so enum-like fields stay uppercase. */
public final class EntityEnumNormalizer {

    private EntityEnumNormalizer() {
    }

    public static void normalize(Object target) {
        if (target == null) {
            return;
        }
        if (target instanceof TimeseriesInstanceConfig entity) {
            entity.setDataType(EnumValues.dataType(entity.getDataType()));
            entity.setSeriesKind(EnumValues.seriesKind(entity.getSeriesKind()));
            entity.setAccessStatus(EnumValues.accessStatus(entity.getAccessStatus()));
        } else if (target instanceof TimeseriesCategory entity) {
            entity.setDataType(EnumValues.dataType(entity.getDataType()));
            entity.setConfirmStatus(EnumValues.confirmStatus(entity.getConfirmStatus()));
        } else if (target instanceof TimeseriesConstraint entity) {
            entity.setEffectiveStatus(EnumValues.effectiveStatus(entity.getEffectiveStatus()));
            entity.setConfirmStatus(EnumValues.confirmStatus(entity.getConfirmStatus()));
            if (entity.getTerms() != null) {
                entity.getTerms().forEach(term -> {
                    if (term != null) {
                        term.setAggregation(EnumValues.aggregation(term.getAggregation()));
                    }
                });
            }
        } else if (target instanceof TimeseriesRelation entity) {
            entity.setRelationType(EnumValues.relationType(entity.getRelationType()));
            entity.setEffectiveStatus(EnumValues.effectiveStatus(entity.getEffectiveStatus()));
            entity.setConfirmStatus(EnumValues.confirmStatus(entity.getConfirmStatus()));
        } else if (target instanceof TimeseriesEvent entity) {
            entity.setEventType(EnumValues.eventType(entity.getEventType()));
            entity.setEventSource(EnumValues.eventSource(entity.getEventSource()));
            entity.setEventLevel(EnumValues.eventLevel(entity.getEventLevel()));
            entity.setConfirmStatus(EnumValues.confirmStatus(entity.getConfirmStatus()));
            entity.setHandleStatus(EnumValues.handleStatus(entity.getHandleStatus()));
        } else if (target instanceof TimeseriesAnomalyTask entity) {
            entity.setStatus(EnumValues.taskStatus(entity.getStatus()));
            entity.setMethods(upperList(entity.getMethods(), EnumValues::detectMethod));
        } else if (target instanceof TimeseriesForecastTask entity) {
            entity.setStatus(EnumValues.taskStatus(entity.getStatus()));
            entity.setModelKey(EnumValues.modelKey(entity.getModelKey()));
        } else if (target instanceof TimeseriesAnomalyResult entity) {
            entity.setEventType(EnumValues.eventType(entity.getEventType()));
            entity.setSource(EnumValues.eventSource(entity.getSource()));
            entity.setSeverity(EnumValues.eventLevel(entity.getSeverity()));
        } else if (target instanceof TimeseriesForecastResult entity) {
            entity.setStatus(EnumValues.upper(entity.getStatus()));
        } else if (target instanceof TimeseriesDataPoint entity) {
            entity.setValueType(EnumValues.valueType(entity.getValueType()));
        } else if (target instanceof TimeseriesProject entity) {
            entity.setStatus(EnumValues.upper(entity.getStatus()));
        } else if (target instanceof InstanceConfigVO vo) {
            vo.setDataType(EnumValues.dataType(vo.getDataType()));
            vo.setSeriesKind(EnumValues.seriesKind(vo.getSeriesKind()));
            vo.setAccessStatus(EnumValues.accessStatus(vo.getAccessStatus()));
        } else if (target instanceof CategoryVO vo) {
            vo.setDataType(EnumValues.dataType(vo.getDataType()));
            vo.setConfirmStatus(EnumValues.confirmStatus(vo.getConfirmStatus()));
        } else if (target instanceof ConstraintVO vo) {
            vo.setEffectiveStatus(EnumValues.effectiveStatus(vo.getEffectiveStatus()));
            vo.setConfirmStatus(EnumValues.confirmStatus(vo.getConfirmStatus()));
            if (vo.getTerms() != null) {
                vo.getTerms().forEach(term -> {
                    if (term != null) {
                        term.setAggregation(EnumValues.aggregation(term.getAggregation()));
                    }
                });
            }
        } else if (target instanceof RelationVO vo) {
            vo.setRelationType(EnumValues.relationType(vo.getRelationType()));
            vo.setEffectiveStatus(EnumValues.effectiveStatus(vo.getEffectiveStatus()));
            vo.setConfirmStatus(EnumValues.confirmStatus(vo.getConfirmStatus()));
        } else if (target instanceof EventListVO vo) {
            vo.setEventType(EnumValues.eventType(vo.getEventType()));
            vo.setEventSource(EnumValues.eventSource(vo.getEventSource()));
            vo.setEventLevel(EnumValues.eventLevel(vo.getEventLevel()));
            vo.setHandleStatus(EnumValues.handleStatus(vo.getHandleStatus()));
        } else if (target instanceof AnomalyTaskVO vo) {
            vo.setStatus(EnumValues.taskStatus(vo.getStatus()));
            vo.setMethods(upperList(vo.getMethods(), EnumValues::detectMethod));
        } else if (target instanceof ForecastTaskVO vo) {
            vo.setStatus(EnumValues.taskStatus(vo.getStatus()));
            vo.setModelKey(EnumValues.modelKey(vo.getModelKey()));
        } else if (target instanceof AnomalyResultVO vo) {
            vo.setEventType(EnumValues.eventType(vo.getEventType()));
            vo.setSource(EnumValues.eventSource(vo.getSource()));
            vo.setStatus(EnumValues.upper(vo.getStatus()));
            vo.setAnomalyLevel(EnumValues.eventLevel(vo.getAnomalyLevel()));
        } else if (target instanceof ForecastResultVO vo) {
            vo.setStatus(EnumValues.upper(vo.getStatus()));
            vo.setWarningLevel(EnumValues.eventLevel(vo.getWarningLevel()));
        }
    }

    private static List<String> upperList(List<String> values, java.util.function.Function<String, String> mapper) {
        if (values == null) {
            return null;
        }
        return values.stream().map(mapper)
                .collect(java.util.stream.Collectors.toCollection(java.util.ArrayList::new));
    }
}
