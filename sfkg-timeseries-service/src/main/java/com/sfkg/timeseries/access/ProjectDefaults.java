package com.sfkg.timeseries.access;

import com.sfkg.timeseries.dto.*;
import com.sfkg.timeseries.common.ApiResult;
import com.sfkg.timeseries.dto.ConstraintSaveRequest;
import com.sfkg.timeseries.dto.ConstraintBatchSaveRequest;
import com.sfkg.timeseries.cache.*;
import java.lang.reflect.Type;
import com.sfkg.timeseries.common.BusinessException;
import com.sfkg.timeseries.common.ProjectIdValidator;
import com.sfkg.timeseries.controller.TimeseriesManualTaskController.RunRequest;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.beans.factory.ObjectFactory;
import org.springframework.web.bind.annotation.ModelAttribute;
import org.springframework.beans.PropertyAccessorFactory;
import org.springframework.core.MethodParameter;
import org.springframework.http.HttpInputMessage;
import org.springframework.http.converter.HttpMessageConverter;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.servlet.mvc.method.annotation.RequestBodyAdviceAdapter;

@RestControllerAdvice(basePackages = "com.sfkg.timeseries.controller")
class ProjectDefaults extends RequestBodyAdviceAdapter {
    private final AccessCatalog catalog;
    private final DeviceQueries queries;
    private final ObjectFactory<HttpServletRequest> requests;

    ProjectDefaults(AccessCatalog catalog, DeviceQueries queries, ObjectFactory<HttpServletRequest> requests) {
        this.catalog = catalog;
        this.queries = queries;
        this.requests = requests;
    }

    private boolean business() {
        var request = requests.getObject();
        String path = request.getRequestURI().substring(request.getContextPath().length());
        return path.startsWith("/api/timeseries/") && !path.equals("/api/timeseries/projects");
    }

    private String resolve(String field) {
        String[] values = requests.getObject().getParameterValues("projectId");
        if (values != null && (values.length != 1 || field != null && !values[0].equals(field)))
            throw new BusinessException(ApiResult.INVALID, "查询参数与请求体中的项目 ID 不一致");
        String id = values == null ? field : values[0];
        if (id == null && catalog.configured()) {
            try { id = catalog.project(); }
            catch (AccessModels.Failure ex) { throw new BusinessException(ex.getMessage()); }
        }
        return ProjectIdValidator.require(id);
    }

    @ModelAttribute
    public void scopeRead() {
        var request = requests.getObject();
        if (business() && ("GET".equals(request.getMethod()) || "HEAD".equals(request.getMethod())))
            request.setAttribute("businessProject",resolve(null));
    }

    @Override public boolean supports(MethodParameter p, Type type, Class<? extends HttpMessageConverter<?>> converter) {
        Class<?> controller = p.getContainingClass();
        return controller != com.sfkg.timeseries.controller.AuthController.class
                && controller != com.sfkg.timeseries.controller.TimeseriesProjectController.class;
    }
    @org.springframework.beans.factory.annotation.Autowired
    private TimeseriesMemoryCache cache;
    @org.springframework.beans.factory.annotation.Autowired
    private TimeseriesCacheManager manager;
    @org.springframework.beans.factory.annotation.Autowired
    private com.sfkg.timeseries.mapper.DerivedSequenceCatalog derivedSequences;

    // Legacy category expansion remains available internally for previously stored rules.
    private void checkInstance(String project,ConstraintSaveRequest rule) {
        if (rule == null || rule.getVariableMapping() == null) throw new BusinessException("Missing variableMapping");
        manager.ensureTableLoaded(CachedTable.INSTANCE_CONFIG);
        manager.ensureTableLoaded(CachedTable.CATEGORY);
        for (String id : rule.getVariableMapping().values()) {
            if (id == null || (cache.getInstanceBySequenceId(project,id) == null && (derivedSequences == null || !derivedSequences.contains(project, id))) || cache.getCategory(project,id).isPresent())
                throw new BusinessException("Expected an unambiguous sequenceId, or specify productKey and map attribute keys: " + id);
        }
        if (rule.getTerms() != null && rule.getTerms().stream().anyMatch(t ->
                t == null || !rule.getVariableMapping().containsKey(t.getVariable())))
            throw new BusinessException("Every term must reference a mapped sequence");
    }

    // Internal synchronisation can upsert; a public PUT must target an existing record.
    private void requireUpdateTarget(Object body) {
        if (body instanceof EventSaveRequest e) {
            manager.ensureTableLoaded(CachedTable.EVENT);
            if (e.getEventId() == null || e.getEventId().isBlank())
                throw new BusinessException(ApiResult.ANALYSIS_INVALID, "修改事件须提供事件 ID");
            if (cache.getEvent(e.getProjectId(), e.getEventId()).isEmpty())
                throw new BusinessException(ApiResult.ANALYSIS_MISSING, "事件不存在");
        } else if (body instanceof CategorySaveRequest c) {
            manager.ensureTableLoaded(CachedTable.CATEGORY);
            requireId(c.getCategoryId());
            if (cache.getCategory(c.getProjectId(), c.getCategoryId()).isEmpty())
                throw new BusinessException(ApiResult.DATA_MISSING, "测点类别不存在");
        } else if (body instanceof RelationSaveRequest r) {
            manager.ensureTableLoaded(CachedTable.RELATION);
            requireId(r.getRelationId());
            if (cache.getRelation(r.getProjectId(), r.getRelationId()).isEmpty())
                throw new BusinessException(ApiResult.DATA_MISSING, "时序关联不存在");
        } else if (body instanceof ConstraintSaveRequest c) {
            manager.ensureTableLoaded(CachedTable.CONSTRAINT);
            requireId(c.getConstraintId());
            if (cache.getConstraint(c.getProjectId(), c.getConstraintId()).isEmpty())
                throw new BusinessException(ApiResult.DATA_MISSING, "约束不存在");
        }
    }

    private void requireId(String id) {
        if (id == null || id.isBlank()) throw new BusinessException(ApiResult.DATA_INVALID, "修改配置须提供原配置 ID");
    }

    @Override public Object afterBodyRead(Object body,HttpInputMessage input,MethodParameter p,Type type,
                                          Class<? extends HttpMessageConverter<?>> converter) {
        if (body instanceof RunRequest run) return new RunRequest(resolve(run.projectId()),run.taskId());
        var bean = PropertyAccessorFactory.forBeanPropertyAccess(body);
        if (!bean.isWritableProperty("projectId")) throw new BusinessException("Missing projectId field");
        bean.setPropertyValue("projectId",resolve((String)bean.getPropertyValue("projectId")));
        if ("PUT".equals(requests.getObject().getMethod())) requireUpdateTarget(body);
        if (body instanceof ConstraintSaveRequest rule && rule.getProductKey() == null)
            checkInstance(rule.getProjectId(),rule);
        if (body instanceof ConstraintBatchSaveRequest batch && batch.getProductKey() == null && batch.getConstraints() != null)
            batch.getConstraints().forEach(rule -> checkInstance(batch.getProjectId(),rule));
        if (body instanceof EventQueryRequest q && q.getDeviceName() != null) queries.filterDevice(q);
        return body;
    }
}
