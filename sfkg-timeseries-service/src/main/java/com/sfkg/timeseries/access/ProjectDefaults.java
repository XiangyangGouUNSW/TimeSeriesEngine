package com.sfkg.timeseries.access;

import com.sfkg.timeseries.dto.EventQueryRequest;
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
            throw new BusinessException("Conflicting projectId values");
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

    // Legacy category expansion remains available internally for previously stored rules.
    private void checkInstance(String project,ConstraintSaveRequest rule) {
        if (rule == null || rule.getVariableMapping() == null) throw new BusinessException("Missing variableMapping");
        manager.ensureTableLoaded(CachedTable.INSTANCE_CONFIG);
        manager.ensureTableLoaded(CachedTable.CATEGORY);
        for (String id : rule.getVariableMapping().values()) {
            if (id == null || cache.getInstanceBySequenceId(project,id) == null || cache.getCategory(project,id).isPresent())
                throw new BusinessException("Expected an unambiguous sequenceId, or specify productKey and map attribute keys: " + id);
        }
        if (rule.getTerms() != null && rule.getTerms().stream().anyMatch(t ->
                t == null || !rule.getVariableMapping().containsKey(t.getVariable())))
            throw new BusinessException("Every term must reference a mapped sequence");
    }

    @Override public Object afterBodyRead(Object body,HttpInputMessage input,MethodParameter p,Type type,
                                          Class<? extends HttpMessageConverter<?>> converter) {
        if (body instanceof RunRequest run) return new RunRequest(resolve(run.projectId()),run.taskId());
        var bean = PropertyAccessorFactory.forBeanPropertyAccess(body);
        if (!bean.isWritableProperty("projectId")) throw new BusinessException("Missing projectId field");
        bean.setPropertyValue("projectId",resolve((String)bean.getPropertyValue("projectId")));
        if (body instanceof ConstraintSaveRequest rule && rule.getProductKey() == null)
            checkInstance(rule.getProjectId(),rule);
        if (body instanceof ConstraintBatchSaveRequest batch && batch.getProductKey() == null && batch.getConstraints() != null)
            batch.getConstraints().forEach(rule -> checkInstance(batch.getProjectId(),rule));
        if (body instanceof EventQueryRequest q && q.getDeviceName() != null) queries.filterDevice(q);
        return body;
    }
}
