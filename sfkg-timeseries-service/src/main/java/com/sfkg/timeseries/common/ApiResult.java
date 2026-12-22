package com.sfkg.timeseries.common;

import com.fasterxml.jackson.annotation.JsonInclude;

@JsonInclude(JsonInclude.Include.ALWAYS)
public record ApiResult<T>(int code, String msg, T data) {
    public static final int NOT_FOUND = 3001001;
    public static final int INVALID = 3001002;
    public static final int INTERNAL = 3001003;
    public static final int UNAVAILABLE = 3001004;
    public static final int UNAUTHORIZED = 3001005;
    public static final int FORBIDDEN = 3001006;
    public static final int PROJECT_CONFLICT = 3001007;
    public static final int ACCESS_MISSING = 3002001;
    public static final int ACCESS_INVALID = 3002002;
    public static final int CONFLICT = 3002003;
    public static final int DATA_MISSING = 3003001;
    public static final int DATA_INVALID = 3003002;
    public static final int DATA_CONFLICT = 3003003;
    public static final int ANALYSIS_MISSING = 3004001;
    public static final int ANALYSIS_INVALID = 3004002;
    public static final int ANALYSIS_CONFLICT = 3004003;

    public static ApiResult<Void> success() {
        return success(null);
    }

    public static <T> ApiResult<T> success(T data) {
        return new ApiResult<>(0, "", data);
    }

    public static ApiResult<Void> successMessage(String logMessage) {
        return success();
    }

    public static <T> ApiResult<T> success(String logMessage, T data) {
        return success(data);
    }

    public static <T> ApiResult<T> fail(int code, String msg) {
        return new ApiResult<>(code, msg == null || msg.isBlank() ? "请求处理失败" : msg, null);
    }
}
