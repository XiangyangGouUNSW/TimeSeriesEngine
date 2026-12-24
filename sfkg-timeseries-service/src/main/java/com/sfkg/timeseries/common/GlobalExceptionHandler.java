package com.sfkg.timeseries.common;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice
public class GlobalExceptionHandler {

    private static final Logger LOG = LoggerFactory.getLogger(GlobalExceptionHandler.class);

    @ExceptionHandler(DownstreamUnavailableException.class)
    public ResponseEntity<ApiResult<Void>> handleDownstreamUnavailable(DownstreamUnavailableException exception) {
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .header(HttpHeaders.RETRY_AFTER, "10")
                .body(ApiResult.fail(ApiResult.UNAVAILABLE, "下游服务暂不可用，请稍后重试"));
    }

    private int invalidCode(jakarta.servlet.http.HttpServletRequest request) {
        String path = request.getRequestURI().substring(request.getContextPath().length());
        if (path.matches("/api/timeseries/(forecast-task-templates|anomaly-task-templates|forecast-tasks|forecast-results|anomaly-tasks|anomaly-results|events|decision)(/.*)?"))
            return ApiResult.ANALYSIS_INVALID;
        if (path.matches("/api/timeseries/(semantic|instances|data|statistics|derived-series|derived-series-templates|window-config)(/.*)?"))
            return ApiResult.DATA_INVALID;
        if (path.matches("/api/timeseries/(devices|super-tables|kafka|table-tree|overview)(/.*)?"))
            return ApiResult.ACCESS_INVALID;
        return ApiResult.INVALID;
    }

    @ExceptionHandler(BusinessException.class)
    public ResponseEntity<ApiResult<Void>> handleBusinessException(BusinessException exception,
            jakarta.servlet.http.HttpServletRequest request) {
        int code = exception.getCode() == 0 ? invalidCode(request) : exception.getCode();
        String msg = exception.getUserMessage();
        if (msg == null) {
            LOG.debug("Business validation rejected: {}", exception.getMessage());
            msg = switch (code) {
                case ApiResult.DATA_INVALID -> "时序配置或数据不合法，请检查测点、数值类型及时间范围";
                case ApiResult.ANALYSIS_INVALID -> "分析或事件参数不合法，请检查任务、事件和关联测点";
                case ApiResult.ACCESS_INVALID -> "接入参数不合法，请检查设备与属性配置";
                default -> "请求参数不合法，请检查项目和必填字段";
            };
        }
        boolean missing = code == ApiResult.NOT_FOUND || code == ApiResult.DATA_MISSING
                || code == ApiResult.ACCESS_MISSING || code == ApiResult.ANALYSIS_MISSING;
        return ResponseEntity.status(missing ? 404 : 200).body(ApiResult.fail(code, msg));
    }

    @ExceptionHandler(io.grpc.StatusRuntimeException.class)
    public ResponseEntity<ApiResult<Void>> grpcFailure(io.grpc.StatusRuntimeException ex,
            jakarta.servlet.http.HttpServletRequest request) {
        int code = invalidCode(request);
        return switch (ex.getStatus().getCode()) {
            case NOT_FOUND -> ResponseEntity.status(404).body(ApiResult.fail(
                    code == ApiResult.ANALYSIS_INVALID ? ApiResult.ANALYSIS_MISSING : ApiResult.DATA_MISSING,
                    "下游未找到请求的资源"));
            case INVALID_ARGUMENT -> ResponseEntity.ok(ApiResult.fail(code, "下游未接受请求参数"));
            default -> ResponseEntity.status(503).body(ApiResult.fail(ApiResult.UNAVAILABLE, "下游服务调用失败"));
        };
    }

    @ExceptionHandler({HttpMessageNotReadableException.class,
            org.springframework.web.bind.ServletRequestBindingException.class,
            org.springframework.beans.TypeMismatchException.class,
            org.springframework.validation.BindException.class,
            org.springframework.web.HttpMediaTypeNotSupportedException.class,
            org.springframework.web.HttpRequestMethodNotSupportedException.class})
    public ResponseEntity<ApiResult<Void>> handleInvalidRequest(Exception exception) {
        return ResponseEntity.ok(ApiResult.fail(ApiResult.INVALID, "请检查请求方法、参数类型和 JSON 格式"));
    }

    @ExceptionHandler({org.springframework.web.servlet.resource.NoResourceFoundException.class,
            org.springframework.web.servlet.NoHandlerFoundException.class})
    public ResponseEntity<ApiResult<Void>> notFound(Exception exception) {
        return ResponseEntity.status(404).body(ApiResult.fail(ApiResult.NOT_FOUND, "请求的资源不存在"));
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<ApiResult<Void>> handleSystemException(Exception exception) {
        LOG.error("unhandled exception: {}", exception.getMessage(), exception);
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(ApiResult.fail(ApiResult.INTERNAL, "服务内部错误"));
    }
}
