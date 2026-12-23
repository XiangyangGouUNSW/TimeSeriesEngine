package com.sfkg.timeseries.dto;

/** Internal provenance. Never bound from an instance task request. */
public record TemplateOrigin(String templateId, String productKey, String deviceInstanceId, long version) {}
