package com.sfkg.timeseries.access;

import static com.sfkg.timeseries.access.AccessModels.JSON;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sfkg.timeseries.client.TimeseriesCoreGrpcClient;
import com.sfkg.timeseries.common.BusinessException;
import com.sfkg.timeseries.dto.DerivedSeriesConfigSaveRequest;
import com.sfkg.timeseries.dto.SyncResult;
import java.nio.file.Path;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;

class DerivedTemplateTests {
    @TempDir Path dir;

    private ObjectNode template() throws Exception {
        return (ObjectNode) JSON.readTree("""
                {"productKey":"pump","key":"p_avg","movingAverage":{"key":"p","windowMs":300000}}
                """);
    }

    @Test void dispatchesAverageForExistingAndLaterDevices() throws Exception {
        var catalog = new AccessCatalog(dir.resolve("test.db").toString(), "", "demo", "localhost:9092");
        catalog.saveTable("demo", "pump", new HashMap<>(Map.of("attributes", Map.of(
                "p", Map.of("dataType", "DOUBLE", "seriesKind", "CONTINUOUS")))), true, false);
        var core = mock(TimeseriesCoreGrpcClient.class);
        when(core.syncDerivedSeriesConfigs(any())).thenReturn(SyncResult.success());
        var templates = new DerivedTemplates(catalog, core);
        String first = device(catalog, "one");
        templates.save("demo", null, template());
        var existing = new TemplateReconciler.Device(first, "one", Map.of("p", "p1"));
        reconcile(templates, List.of(existing));
        String second = device(catalog, "two");
        reconcile(templates, List.of(existing, new TemplateReconciler.Device(second, "two", Map.of())));
        verify(core).syncDerivedSeriesConfigs(any());
        reconcile(templates, List.of(existing, new TemplateReconciler.Device(second, "two", Map.of("p", "p2"))));
        var requests = ArgumentCaptor.forClass(DerivedSeriesConfigSaveRequest.class);
        verify(core, times(2)).syncDerivedSeriesConfigs(requests.capture());
        var averages = requests.getAllValues().stream().map(r -> r.getItems().get(0).getMovingAverage()).toList();
        assertEquals(List.of("p1", "p2"), averages.stream().map(a -> a.getSequenceId()).toList());
        assertEquals(300000L, averages.get(0).getWindowMs());
        assertEquals(1, averages.get(0).getMinSamples());
        var bound = new HashSet<String>();
        templates.forEachBinding((project,item) -> bound.add(item.item().getMovingAverage().getSequenceId()),
                (project,id) -> fail("unexpected pending binding"));
        assertEquals(Set.of("p1","p2"),bound);
    }

    @Test void bindsExpressionPerDeviceAndRejectsMalformedTrees() throws Exception {
        var catalog = new AccessCatalog(dir.resolve("test.db").toString(), "", "demo", "localhost:9092");
        catalog.saveTable("demo","pump",new HashMap<>(Map.of("attributes", Map.of(
                "p", Map.of("dataType","DOUBLE","seriesKind","CONTINUOUS")))),true,false);
        var core = mock(TimeseriesCoreGrpcClient.class);
        when(core.syncDerivedSeriesConfigs(any())).thenReturn(SyncResult.success());
        var templates = new DerivedTemplates(catalog,core);
        var body = (ObjectNode) JSON.readTree("""
            {"productKey":"pump","key":"power","expression":{"binary":{"operator":"DIVIDE",
             "left":{"binary":{"operator":"MULTIPLY","left":{"key":"p"},"right":{"key":"p"}}},
             "right":{"constant":2}}}}
            """);
        var invalid = body.deepCopy();
        ((ObjectNode) invalid.at("/expression/binary/right")).put("constant",0);
        assertThrows(BusinessException.class, () -> templates.save("demo",null,invalid));
        assertThrows(BusinessException.class, () -> templates.save("demo",null,body.deepCopy().put("movingAverage",1)));
        templates.save("demo",null,body);
        reconcile(templates,List.of(new TemplateReconciler.Device(device(catalog,"one"),"one",Map.of("p","a")),
                new TemplateReconciler.Device(device(catalog,"two"),"two",Map.of("p","b"))));
        var request = ArgumentCaptor.forClass(DerivedSeriesConfigSaveRequest.class);
        verify(core, times(2)).syncDerivedSeriesConfigs(request.capture());
        var ids = new HashSet<String>();
        for (var call : request.getAllValues()) {
            var item = call.getItems().get(0);
            var root = item.getExpression().getBinary();
            assertEquals("DIVIDE",root.getOperator());
            assertEquals(2.0,root.getRight().getConstant());
            var product = root.getLeft().getBinary();
            assertEquals(product.getLeft().getSequenceId(),product.getRight().getSequenceId());
            ids.add(product.getLeft().getSequenceId());
        }
        assertEquals(Set.of("a","b"),ids);
    }

    @Test void rejectsInvalidWindowAndMultipleFormulas() throws Exception {
        var raw = JSON.readTree("{\"p\":{\"dataType\":\"DOUBLE\",\"seriesKind\":\"CONTINUOUS\"}}");
        var config = template();
        ((ObjectNode) config.get("movingAverage")).put("windowMs", 0);
        assertThrows(BusinessException.class, () -> DerivedFormula.resolve(raw, List.of(config)));
        ((ObjectNode) config.get("movingAverage")).put("windowMs", 1000);
        config.putObject("linearCombination");
        assertThrows(BusinessException.class, () -> DerivedFormula.resolve(raw, List.of(config)));
    }

    @Test void resolvesWindowAggregationAndRejectsSample() throws Exception {
        var raw = JSON.readTree("{\"p\":{\"dataType\":\"DOUBLE\",\"seriesKind\":\"CONTINUOUS\"}}");
        var config = template();
        var formula = (ObjectNode) config.remove("movingAverage");
        config.set("windowAggregation", formula.put("aggregation", "MAXIMUM"));
        var item = DerivedFormula.resolve(raw, List.of(config)).get("p_avg").item("out", Map.of("p", "p1"));
        assertEquals("p1", item.getWindowAggregation().getSequenceId());
        assertEquals(DerivedSeriesConfigSaveRequest.WindowFunction.MAXIMUM,
                item.getWindowAggregation().getAggregation());
        formula.put("aggregation", "SAMPLE");
        assertThrows(BusinessException.class, () -> DerivedFormula.resolve(raw, List.of(config)));
    }

    private String device(AccessCatalog catalog, String key) {
        return catalog.createDevice("demo", new HashMap<>(Map.of("deviceKey", key, "productKey", "pump")))
                .path("id").asText();
    }

    private void reconcile(DerivedTemplates templates, List<TemplateReconciler.Device> devices) {
        var work = new ArrayList<Runnable>();
        templates.plan("demo", "pump", new TemplateReconciler.Index(Map.of("pump", devices), Map.of()), work);
        work.forEach(Runnable::run);
    }
}
