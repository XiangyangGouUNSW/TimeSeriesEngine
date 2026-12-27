package com.sfkg.timeseries.dto;

import java.time.LocalDateTime;
import java.util.List;
import lombok.Data;

@Data
public class PointEventsRequest {
    private String projectId;
    private String sequenceId;
    private LocalDateTime timestamp;
    private List<Point> points;

    public record Point(String sequenceId, LocalDateTime timestamp) {}
}
