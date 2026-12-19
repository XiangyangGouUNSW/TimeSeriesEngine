package com.sfkg.timeseries.access;

import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.sfkg.timeseries.common.GlobalExceptionHandler;
import com.sfkg.timeseries.controller.*;
import com.sfkg.timeseries.service.*;
import org.junit.jupiter.api.*;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;

class BusinessProjectTests {
    final AccessCatalog catalog = mock(AccessCatalog.class);
    final TimeseriesInstanceService instances = mock(TimeseriesInstanceService.class);
    final TimeseriesEventService events = mock(TimeseriesEventService.class);
    MockMvc mvc;

    @BeforeEach void setup() {
        mvc = MockMvcBuilders.standaloneSetup(new TimeseriesInstanceController(instances),
                        new TimeseriesEventController(events))
                .setControllerAdvice(new ProjectDefaults(catalog,mock(DeviceQueries.class),() ->
                        ((ServletRequestAttributes)RequestContextHolder.currentRequestAttributes()).getRequest()),
                        new GlobalExceptionHandler()).build();
    }

    @Test void missingAndConflictingProjectsNeverReachStorage() throws Exception {
        mvc.perform(get("/api/timeseries/instances")).andExpect(status().isBadRequest());
        mvc.perform(post("/api/timeseries/instances/query").contentType("application/json").content("{}"))
                .andExpect(status().isBadRequest());
        mvc.perform(post("/api/timeseries/instances/query?projectId=a").contentType("application/json")
                .content("{\"projectId\":\"b\"}")).andExpect(status().isBadRequest());
        mvc.perform(get("/api/timeseries/events/e?projectId=a&projectId=b")).andExpect(status().isBadRequest());
        verifyNoInteractions(instances,events);
    }

    @Test void explicitAndDefaultProjects() throws Exception {
        when(catalog.configured()).thenReturn(true);
        when(catalog.project()).thenReturn("fallback");
        mvc.perform(get("/api/timeseries/instances")).andExpect(status().isOk());
        mvc.perform(get("/api/timeseries/instances?projectId=a")).andExpect(status().isOk());
        mvc.perform(post("/api/timeseries/instances/query").contentType("application/json").content("{}"))
                .andExpect(status().isOk());
        mvc.perform(get("/api/timeseries/events/e?projectId=b")).andExpect(status().isOk());
        verify(instances,times(2)).queryInstanceConfigs(argThat(q -> "fallback".equals(q.getProjectId())));
        verify(instances).queryInstanceConfigs(argThat(q -> "a".equals(q.getProjectId())));
        verify(events).getEventDetail("b","e");
    }
}
