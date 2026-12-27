package com.sfkg.timeseries.controller;

import static com.sfkg.timeseries.common.JsonSuccessResponse.returnSuccess;

import com.sfkg.timeseries.common.ApiResult;
import com.sfkg.timeseries.dto.EventDetailQueryRequest;
import com.sfkg.timeseries.dto.EventQueryRequest;
import com.sfkg.timeseries.dto.EventSaveRequest;
import com.sfkg.timeseries.service.TimeseriesEventService;
import com.sfkg.timeseries.vo.EventDetailVO;
import com.sfkg.timeseries.vo.EventListVO;
import java.util.List;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/timeseries/events")
public class TimeseriesEventController {

    private final TimeseriesEventService eventService;

    public TimeseriesEventController(TimeseriesEventService eventService) {
        this.eventService = eventService;
    }

    @PostMapping("/by-points")
    public ApiResult<List<com.sfkg.timeseries.service.PointEvents.Result>> eventsByPoints(
            @RequestBody com.sfkg.timeseries.dto.PointEventsRequest request) {
        return returnSuccess("point event query success", eventService.eventsByPoints(request));
    }

    @GetMapping(produces = MediaType.APPLICATION_JSON_VALUE)
    public ApiResult<List<EventListVO>> listEvents(@RequestAttribute("businessProject") String projectId) {
        var request = new EventQueryRequest();
        request.setProjectId(projectId);
        List<EventListVO> data = eventService.listEvents(request);
        return returnSuccess("event list query success", data);
    }

    @PostMapping(value = "/query", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public ApiResult<List<EventListVO>> listEventsByJson(@RequestBody EventQueryRequest request) {
        if (request.getDeviceName() != null &&
                (request.getRelatedSequences() == null || request.getRelatedSequences().isEmpty())) {
            return returnSuccess("event list query success", List.of());
        }
        List<EventListVO> data = eventService.listEvents(request);
        return returnSuccess("event list query success", data);
    }

    @GetMapping(value = "/{eventId}", produces = MediaType.APPLICATION_JSON_VALUE)
    public ApiResult<EventDetailVO> getEventDetail(
            @PathVariable String eventId,
            @RequestAttribute("businessProject") String projectId) {
        EventDetailVO data = eventService.getEventDetail(projectId, eventId);
        return returnSuccess("event detail query success", data);
    }

    @PostMapping(value = "/detail", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public ApiResult<EventDetailVO> getEventDetailByJson(@RequestBody EventDetailQueryRequest request) {
        EventDetailVO data = eventService.getEventDetail(request.getProjectId(), request.getEventId());
        return returnSuccess("event detail query success", data);
    }

    @PostMapping(consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public ApiResult<Void> saveEvent(@RequestBody EventSaveRequest request) {
        eventService.saveEvent(request);
        return returnSuccess("event save success");
    }

    @PutMapping(consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public ApiResult<Void> updateEvent(@RequestBody EventSaveRequest request) {
        eventService.saveEvent(request);
        return returnSuccess("event update success");
    }
}
