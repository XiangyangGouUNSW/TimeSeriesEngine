package com.sfkg.timeseries.access;

import com.sfkg.timeseries.dto.EventQueryRequest;
import java.lang.reflect.Type;
import java.util.Set;
import org.springframework.beans.PropertyAccessorFactory;
import org.springframework.core.MethodParameter;
import org.springframework.http.HttpInputMessage;
import org.springframework.http.converter.HttpMessageConverter;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.servlet.mvc.method.annotation.RequestBodyAdviceAdapter;

@RestControllerAdvice
class ProjectDefaults extends RequestBodyAdviceAdapter {
    private static final Set<String> CONTROLLERS = Set.of("TimeseriesInstanceController","TimeseriesSemanticController",
            "TimeseriesForecastTaskController","TimeseriesAnomalyTaskController","TimeseriesManualTaskController",
            "TimeseriesEventController","TimeseriesDataController");
    private final org.springframework.beans.factory.ObjectProvider<AccessCatalog> catalogs;
    private final org.springframework.beans.factory.ObjectProvider<DeviceQueries> queries;
    ProjectDefaults(org.springframework.beans.factory.ObjectProvider<AccessCatalog> catalogs,
                    org.springframework.beans.factory.ObjectProvider<DeviceQueries> queries) {
        this.catalogs = catalogs;
        this.queries = queries;
    }
    @Override public boolean supports(MethodParameter p, Type type, Class<? extends HttpMessageConverter<?>> converter) {
        return CONTROLLERS.contains(p.getContainingClass().getSimpleName());
    }
    @Override public Object afterBodyRead(Object body,HttpInputMessage input,MethodParameter p,Type type,
                                          Class<? extends HttpMessageConverter<?>> converter) {
        var catalog = catalogs.getIfAvailable();
        var bean = PropertyAccessorFactory.forBeanPropertyAccess(body);
        if (catalog != null && catalog.configured() && bean.isWritableProperty("projectId")
                && bean.getPropertyValue("projectId") == null) bean.setPropertyValue("projectId",catalog.project());
        if (body instanceof EventQueryRequest q && q.getDeviceName() != null) queries.getObject().filterDevice(q);
        return body;
    }
}
