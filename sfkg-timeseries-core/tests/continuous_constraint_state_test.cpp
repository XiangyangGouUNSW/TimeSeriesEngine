#include <cassert>
#include <iostream>

#include "sfkg/timeseries/core/alignment_service.hpp"
#include "sfkg/timeseries/core/constraint_check_engine.hpp"
#include "sfkg/timeseries/core/grpc/constraint_result_receiver_client.hpp"
#include "sfkg/timeseries/core/grpc/timeseries_core_grpc_service.hpp"
#include "sfkg/timeseries/core/history_query_service.hpp"
#include "sfkg/timeseries/core/ingest_service.hpp"
#include "sfkg/timeseries/core/internal/taos_client.hpp"
#include "sfkg/timeseries/core/runtime_config_registry.hpp"
#include "sfkg/timeseries/core/statistics_service.hpp"
#include "sfkg/timeseries/core/storage_service.hpp"
#include "sfkg/timeseries/core/window_service.hpp"

namespace core = sfkg::timeseries::core;
namespace core_grpc = sfkg::timeseries::core::grpc;
namespace proto = sfkg::timeseries::core::v1;

namespace {

proto::IngestDataResponse ingest(
    core_grpc::TimeseriesCoreGrpcService& service,
    const std::string& sequence_id,
    core::Timestamp time,
    double value) {
    proto::IngestDataRequest request;
    request.set_project_id("project-a");
    auto* point = request.add_points();
    point->set_sequence_id(sequence_id);
    point->set_time(time);
    point->mutable_value()->set_double_value(value);
    proto::IngestDataResponse response;
    const auto status = service.ingestData(nullptr, &request, &response);
    assert(status.ok());
    return response;
}

}  // namespace

int main() {
    core::RuntimeConfigRegistry registry;
    core::RuntimeInstanceConfig temperature;
    temperature.sequence_id = "temperature";
    temperature.data_source_id = "source";
    temperature.external_sequence_id = "temperature";
    temperature.category_id = "temperature";
    temperature.data_type = "double";
    temperature.series_kind = core::SeriesKind::Continuous;
    core::RuntimeInstanceConfig pressure = temperature;
    pressure.sequence_id = "pressure";
    pressure.external_sequence_id = "pressure";
    pressure.category_id = "pressure";
    core::RuntimeConfigSnapshot<core::RuntimeInstanceConfig>
        instance_snapshot;
    instance_snapshot.project_id = "project-a";
    instance_snapshot.items = {temperature, pressure};
    assert(registry.replaceInstanceConfigs(instance_snapshot).code ==
        core::OperationCode::Ok);

    core::ConstraintRule rule;
    rule.constraint_id = "temperature-upper";
    rule.rule_set_id = "temperature";
    rule.project_id = "project-a";
    rule.variable_mapping = {{"x", "temperature"}};
    rule.upper_bound = 10.0;
    rule.terms = {{"x", 1.0, 0}};
    core::RuntimeConfigSnapshot<core::RuntimeConstraintConfig>
        constraint_snapshot;
    constraint_snapshot.project_id = "project-a";
    auto alternative = rule;
    alternative.constraint_id = "temperature-alternative";
    alternative.upper_bound = 12.0;
    alternative.or_group_id = "bounds";
    rule.or_group_id = "bounds";
    auto independent = rule;
    independent.constraint_id = "pressure-upper";
    independent.rule_set_id = "pressure";
    independent.variable_mapping = {{"x", "pressure"}};
    independent.upper_bound = 100.0;
    constraint_snapshot.items = {
        {rule, true, "project-a"},
        {alternative, true, "project-a"},
        {independent, true, "project-a"}};
    assert(registry.replaceConstraints(constraint_snapshot).code ==
        core::OperationCode::Ok);

    core::IngestService ingest_service(registry);
    core::internal::TaosClient taos;
    core::StorageService storage(taos);
    core::WindowService window;
    assert(window.configureWindowSize("project-a", 1'000).code ==
           core::OperationCode::Ok);
    core::AlignmentService alignment(registry);
    core::StatisticsService statistics;
    core::ConstraintCheckEngine constraints;
    core::HistoryQueryService history(registry, taos);
    // An empty address makes delivery fail after enqueue, but enqueue itself
    // remains observable and does not require opening a test socket.
    core_grpc::ConstraintResultReceiverClient receiver("");
    core_grpc::TimeseriesCoreGrpcService service(
        ingest_service,
        storage,
        window,
        alignment,
        statistics,
        constraints,
        history,
        registry,
        receiver);

    auto response = ingest(service, "pressure", 1, 1.0);
    assert(response.constraint_notification_result().message().find(
               "notification skipped") != std::string::npos);
    response = ingest(service, "temperature", 1, 20.0);
    assert(response.constraint_notification_result().code() ==
           proto::OPERATION_CODE_OK);
    assert(response.constraint_notification_result().message() ==
           "constraint result notification queued");

    response = ingest(service, "temperature", 2, 20.0);
    assert(response.constraint_notification_result().code() ==
           proto::OPERATION_CODE_OK);
    assert(response.constraint_notification_result().message() ==
           "constraint state unchanged; notification skipped");

    // Correcting the violating timestamp clears the cached window state.
    response = ingest(service, "temperature", 1, 5.0);
    assert(response.constraint_notification_result().message() ==
           "constraint state unchanged; notification skipped");
    response = ingest(service, "temperature", 2, 5.0);
    assert(response.constraint_notification_result().message() ==
           "constraint result notification queued");
    response = ingest(service, "pressure", 3, 2.0);
    assert(response.constraint_notification_result().message().find(
               "notification skipped") != std::string::npos);

    // A two-millisecond trailing count expires old samples even though the
    // project retains them for a full second.
    auto count = rule;
    count.constraint_id = "temperature-count";
    count.rule_set_id = "count";
    count.upper_bound = 1;
    count.terms = {{"x", 1.0, 0, core::ConstraintAggregation::Count, 2}};
    constraint_snapshot.items = {{count, true, "project-a"}};
    assert(registry.replaceConstraints(constraint_snapshot).code == core::OperationCode::Ok);
    response = ingest(service, "temperature", 10, 5.0);
    assert(response.constraint_notification_result().message().find("notification skipped") != std::string::npos);
    response = ingest(service, "temperature", 11, 5.0);
    assert(response.constraint_notification_result().message() == "constraint result notification queued");
    response = ingest(service, "temperature", 13, 5.0);
    assert(response.constraint_notification_result().message() == "constraint result notification queued");

    std::cout << "continuous_constraint_state_test passed\n";
    return 0;
}
