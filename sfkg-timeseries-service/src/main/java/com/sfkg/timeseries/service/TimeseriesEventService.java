package com.sfkg.timeseries.service;

import com.sfkg.timeseries.dto.EventQueryRequest;
import com.sfkg.timeseries.dto.EventSaveRequest;
import com.sfkg.timeseries.entity.TimeseriesEvent;
import com.sfkg.timeseries.vo.EventDetailVO;
import com.sfkg.timeseries.vo.EventListVO;
import java.util.List;

public interface TimeseriesEventService {

    List<EventListVO> listEvents(EventQueryRequest request);

    List<PointEvents.Result> eventsByPoints(com.sfkg.timeseries.dto.PointEventsRequest request);

    EventDetailVO getEventDetail(String eventId);

    EventDetailVO getEventDetail(String projectId, String eventId);

    String saveEvent(EventSaveRequest request);

    String saveEventEntity(TimeseriesEvent entity);

    void validateEventRelations(EventSaveRequest request);

    EventDetailVO enrichEventDetail(String eventId);

    void syncEventToGraph(String eventId);
}
