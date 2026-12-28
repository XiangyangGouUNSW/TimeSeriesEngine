#pragma once

#include <optional>

#include "sfkg/timeseries/core/types.hpp"

namespace sfkg::timeseries::core::internal {

struct WindowSample {
    Timestamp time{};
    double value{};
};

struct WindowStatistics {
    std::size_t count{};
    long double sum{};
    double minimum{};
    double maximum{};
    WindowSample first;
    WindowSample last;

    std::optional<double> aggregate(ConstraintAggregation function) const {
        if (function == ConstraintAggregation::Count) return static_cast<double>(count);
        if (count == 0) return std::nullopt;
        switch (function) {
            case ConstraintAggregation::Average: return static_cast<double>(sum / count);
            case ConstraintAggregation::Minimum: return minimum;
            case ConstraintAggregation::Maximum: return maximum;
            case ConstraintAggregation::Latest: return last.value;
            case ConstraintAggregation::Rate:
                if (first.time == last.time) return std::nullopt;
                return static_cast<double>(
                    (static_cast<long double>(last.value) - first.value) * 1000 /
                    (static_cast<long double>(last.time) - first.time));
            default: return std::nullopt;
        }
    }
};

}  // namespace sfkg::timeseries::core::internal
