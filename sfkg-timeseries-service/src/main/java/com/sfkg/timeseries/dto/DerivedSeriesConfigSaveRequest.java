package com.sfkg.timeseries.dto;

import java.util.List;
import lombok.Data;

@Data
public class DerivedSeriesConfigSaveRequest {
    private String projectId;

    private List<DerivedSeriesConfigItem> items;

    @Data
    public static class DerivedSeriesConfigItem {
        private String derivedSequenceId;
        private boolean enabled;
        private LinearCombinationDTO linearCombination;
        private DerivedExpressionDTO expression;
        private MovingAverageDTO movingAverage;
        private WindowAggregationDTO windowAggregation;
    }

    @Data
    public static class MovingAverageDTO {
        private String sequenceId;
        private Long windowMs;
        private Integer minSamples;
    }

    public enum WindowFunction {
        AVERAGE, MAXIMUM, MINIMUM, COUNT, LATEST, RATE
    }

    @Data
    public static class WindowAggregationDTO {
        private String sequenceId;
        private Long windowMs;
        private Integer minSamples;
        private WindowFunction aggregation;
    }

    @Data
    public static class LinearTermDTO {
        private String sequenceId;
        private Double coefficient;
    }

    @Data
    public static class LinearCombinationDTO {
        private List<LinearTermDTO> terms;
        private Double bias;
    }

    @Data
    public static class DerivedExpressionDTO {
        private String sequenceId;
        private Double constant;
        private DerivedBinaryExpressionDTO binary;
    }

    @Data
    public static class DerivedBinaryExpressionDTO {
        private String operator;
        private DerivedExpressionDTO left;
        private DerivedExpressionDTO right;
    }
}
