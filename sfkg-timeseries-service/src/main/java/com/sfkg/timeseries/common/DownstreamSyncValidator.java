package com.sfkg.timeseries.common;

import com.sfkg.timeseries.dto.SyncResult;

/** Converts a negative downstream acknowledgement into a failed REST operation. */
public final class DownstreamSyncValidator {

    private DownstreamSyncValidator() {
    }

    public static void requireSuccess(String downstream, SyncResult result) {
        if (result == null || !result.isSuccess()) {
            String detail = result == null || result.getMessage() == null || result.getMessage().isBlank()
                    ? "no acknowledgement returned"
                    : result.getMessage();
            throw new BusinessException("Core".equals(downstream) ? ApiResult.DATA_INVALID : ApiResult.ANALYSIS_INVALID,
                    "下游服务未接受配置，请检查配置内容", downstream + " rejected the configuration: " + detail);
        }
    }
}
