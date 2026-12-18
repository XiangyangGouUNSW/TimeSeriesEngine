#include "sfkg/timeseries/core/ingest_service.hpp"

#include <algorithm>
#include <string>
#include <unordered_map>
#include <utility>

#include "sfkg/timeseries/core/data_validation.hpp"
#include "operation_helpers.hpp"

namespace sfkg::timeseries::core {
namespace {

struct CachedResolution {
    std::optional<SequenceId> sequence_id;
    std::optional<RuntimeInstanceConfig> instance;
    TimeseriesValueKind expected_kind{TimeseriesValueKind::Unknown};
    OperationCode error_code{OperationCode::InvalidArgument};
    std::string error;
};

std::string externalKey(
    const std::string& data_source_id,
    const std::string& external_sequence_id) {
    std::string key;
    key.reserve(data_source_id.size() + external_sequence_id.size() + 1);
    key.append(data_source_id);
    key.push_back('\0');
    key.append(external_sequence_id);
    return key;
}

}  // namespace

IngestResult IngestService::ingestAndResolveData(
    const ProjectId& project_id,
    const std::vector<TimeseriesIngestData>& input) const {
    IngestResult result;
    result.project_id = project_id;
    result.resolved_data.project_id = project_id;
    if (input.empty()) {
        result.operation = internal::invalidArgument(
            "ingest points must not be empty");
        return result;
    }

    result.resolved_data.points.reserve(input.size());
    OperationCode first_error_code = OperationCode::InvalidArgument;
    std::string first_error;
    std::size_t failed_count = 0;

    // A batch normally contains many samples for a small number of sequences.
    // Cache registry resolution per identifier so static metadata is checked
    // once while every newly arrived value is still validated exactly once.
    std::unordered_map<SequenceId, CachedResolution> sequence_cache;
    std::unordered_map<std::string, CachedResolution> external_cache;
    const auto cache_reserve = std::min<std::size_t>(input.size(), 1024);
    sequence_cache.reserve(cache_reserve);
    external_cache.reserve(cache_reserve);

    for (const auto& point : input) {
        std::string error;
        OperationCode error_code = OperationCode::InvalidArgument;
        const CachedResolution* resolution = nullptr;

        if (!point.project_id.empty() && point.project_id != project_id) {
            error = "point project_id does not match request project_id";
        } else if (point.sequence_id) {
            if (point.sequence_id->empty()) {
                error = "sequence_id must not be empty";
            } else if (point.sequence_id->size() >
                       validation::kMaxSequenceIdBytes) {
                error = "sequence_id exceeds storage capacity";
            } else {
                const auto [found, inserted] = sequence_cache.try_emplace(
                    *point.sequence_id);
                auto& cached = found->second;
                if (inserted) {
                    cached.sequence_id = *point.sequence_id;
                    cached.instance = configs_.findInstance(
                        project_id, *point.sequence_id);
                    if (!cached.instance) {
                        cached.error = "sequence is not registered: " +
                            *point.sequence_id;
                        cached.error_code = OperationCode::NotFound;
                    } else {
                        cached.expected_kind = validation::expectedValueKind(
                            cached.instance->data_type);
                    }
                }
                resolution = &cached;
            }
        } else {
            if (point.data_source_id.empty() ||
                point.external_sequence_id.empty()) {
                error =
                    "sequence_id or both external identifiers are required";
            } else {
                const auto key = externalKey(
                    point.data_source_id, point.external_sequence_id);
                const auto [found, inserted] = external_cache.try_emplace(key);
                auto& cached = found->second;
                if (inserted) {
                    cached.sequence_id = configs_.resolveSequenceId(
                        project_id,
                        point.data_source_id, point.external_sequence_id);
                    if (!cached.sequence_id) {
                        cached.error =
                            "sequence is not registered for external identifiers: " +
                            point.data_source_id + ":" +
                            point.external_sequence_id;
                        cached.error_code = OperationCode::NotFound;
                    } else {
                        cached.instance = configs_.findInstance(
                            project_id, *cached.sequence_id);
                        if (!cached.instance) {
                            cached.error =
                                "resolved sequence has no registered instance: " +
                                *cached.sequence_id;
                            cached.error_code = OperationCode::NotFound;
                        } else {
                            cached.expected_kind =
                                validation::expectedValueKind(
                                    cached.instance->data_type);
                        }
                    }
                }
                resolution = &cached;
            }
        }

        if (error.empty() && resolution != nullptr &&
            !resolution->error.empty()) {
            error = resolution->error;
            error_code = resolution->error_code;
        }
        if (error.empty() && point.sequence_id &&
            !point.data_source_id.empty() &&
            !point.external_sequence_id.empty() && resolution->instance &&
            (resolution->instance->data_source_id != point.data_source_id ||
             resolution->instance->external_sequence_id !=
                 point.external_sequence_id)) {
            error = "external identifiers do not match sequence_id: " +
                *point.sequence_id;
        }
        if (error.empty()) {
            if (const auto* value_error = validation::validateValue(
                    point.value, resolution->expected_kind)) {
                error = value_error;
            }
        }

        if (!error.empty()) {
            ++failed_count;
            if (first_error.empty()) {
                first_error_code = error_code;
                first_error = std::move(error);
            }
            continue;
        }

        result.resolved_data.points.push_back({
            point.time, *resolution->sequence_id, point.value, project_id});
    }

    const auto success_count = result.resolved_data.points.size();
    if (success_count == 0) {
        result.operation = internal::makeOperationResult(
            first_error_code,
            0,
            failed_count,
            first_error.empty() ? "no ingest points were resolved" : first_error);
    } else if (failed_count != 0) {
        result.operation = internal::makeOperationResult(
            OperationCode::PartialSuccess,
            success_count,
            failed_count,
            "some ingest points could not be resolved: " + first_error);
    } else {
        result.operation = internal::ok(
            success_count, "ingest points resolved");
    }
    return result;
}

IngestResult IngestService::ingestAndResolveData(
    const std::vector<TimeseriesIngestData>& input) const {
    const auto project_id = input.empty() || input.front().project_id.empty()
        ? ProjectId{"default"}
        : input.front().project_id;
    return ingestAndResolveData(project_id, input);
}

}  // namespace sfkg::timeseries::core
