package com.sfkg.timeseries.common;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class JsonSuccessResponse {

    private static final Logger LOG = LoggerFactory.getLogger(JsonSuccessResponse.class);
    private static final ObjectMapper OBJECT_MAPPER = JsonMapper.builder().build();

    private JsonSuccessResponse() {
    }

    public static ApiResult<Void> parseAndReturn(String requestBody, String successMessage) throws JsonProcessingException {
        parseJson(requestBody);
        return returnSuccess(successMessage);
    }

    public static ApiResult<Void> returnSuccess(String successMessage) {
        LOG.info(successMessage);
        return ApiResult.successMessage(successMessage);
    }

    public static <T> ApiResult<T> returnSuccess(String successMessage, T data) {
        LOG.info(successMessage);
        return ApiResult.success(successMessage, data);
    }

    private static void parseJson(String requestBody) throws JsonProcessingException {
        String json = requestBody == null ? "" : requestBody.trim();
        if (json.isEmpty()) {
            json = "{}";
        }
        OBJECT_MAPPER.readTree(json);
    }
}
