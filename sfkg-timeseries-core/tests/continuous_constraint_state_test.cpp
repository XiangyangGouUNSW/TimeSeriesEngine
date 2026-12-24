#include <cassert>
#include <iostream>
#include <limits>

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

    // Replay the documented alarm timeline through the ingest and sync RPCs.
    for (const auto cooldown : {0, 60'000}) {
        const core::Timestamp start = cooldown == 0 ? 1'000'000 : 2'000'000;
        assert(window.configureWindowSize("project-a", 200'000).code == core::OperationCode::Ok);
        proto::SyncConstraintsRequest configuration;
        configuration.set_project_id("project-a");
        configuration.add_remove_ids("temperature-count");
        configuration.add_remove_ids("temp");
        configuration.add_remove_ids("press");
        for (const auto& member : {"temp", "press"}) {
            auto* item = configuration.add_items();
            item->set_enabled(true);
            auto* atom = item->mutable_rule();
            atom->set_constraint_id(member);
            atom->set_member_id(member);
            atom->set_rule_set_id("alarm");
            atom->set_rule_instance_id("pump");
            atom->set_lower_bound(10);
            atom->set_lower_inclusive(false);
            atom->set_duration_ms(30'000);
            atom->set_cooldown_ms(cooldown);
            atom->add_abnormal_postfix("id:temp");
            atom->add_abnormal_postfix("id:press");
            atom->add_abnormal_postfix("And");
            (*atom->mutable_variable_mapping())["x"] =
                std::string(member) == "temp" ? "temperature" : "pressure";
            auto* term = atom->add_terms();
            term->set_variable("x");
            term->set_coefficient(1);
        }
        proto::SyncConfigResponse synced;
        assert(service.syncConstraints(nullptr, &configuration, &synced).ok());
        assert(synced.operation().code() == proto::OPERATION_CODE_OK);
        const auto step = [&](int seconds, double pressure_value, bool notification_expected) {
            proto::IngestDataRequest request;
            request.set_project_id("project-a");
            for (auto sequence : {"temperature", "pressure"}) {
                auto* point = request.add_points();
                point->set_time(start + seconds * 1000);
                point->set_sequence_id(sequence);
                point->mutable_value()->set_double_value(
                    std::string(sequence) == "temperature" ? 20 : pressure_value);
            }
            proto::IngestDataResponse observed;
            assert(service.ingestData(nullptr, &request, &observed).ok());
            assert((observed.constraint_notification_result().message() ==
                "constraint result notification queued") == notification_expected);
        };
        step(0, 10, false);
        step(10, 20, false);
        step(39, 20, false);
        step(40, 20, true);
        step(100, 20, cooldown > 0);
        step(110, 10, true); // recovery of the open incident(s)
        step(120, 20, false);
        step(150, 20, cooldown == 0);
        step(160, 20, cooldown > 0);

        auto invalid = configuration;
        invalid.mutable_items(0)->mutable_rule()->set_lower_bound(
            std::numeric_limits<double>::infinity());
        assert(service.syncConstraints(nullptr, &invalid, &synced).ok());
        assert(synced.operation().code() != proto::OPERATION_CODE_OK);
        assert(registry.allEnabledConstraints("project-a").size() == 2);
        configuration.clear_items();
        assert(service.syncConstraints(nullptr, &configuration, &synced).ok());
        assert(registry.allEnabledConstraints("project-a").empty());
        step(230, 20, false);
    }

    // Two alternatives may take turns without interrupting the whole condition.
    proto::SyncConstraintsRequest alternating;
    alternating.set_project_id("project-a");
    for (auto member : {"temperature", "pressure"}) {
        auto* item = alternating.add_items();
        item->set_enabled(true);
        auto* rule = item->mutable_rule();
        rule->set_constraint_id(member);
        rule->set_member_id(member);
        rule->set_rule_set_id("alternating");
        rule->set_rule_instance_id("pump");
        rule->set_lower_bound(10);
        rule->set_lower_inclusive(false);
        rule->set_duration_ms(30'000);
        rule->add_abnormal_postfix("id:temperature");
        rule->add_abnormal_postfix("id:pressure");
        rule->add_abnormal_postfix("Or");
        (*rule->mutable_variable_mapping())["x"] = member;
        rule->add_terms()->set_variable("x");
        rule->mutable_terms(0)->set_coefficient(1);
    }
    proto::SyncConfigResponse synced;
    assert(service.syncConstraints(nullptr, &alternating, &synced).ok());
    assert(synced.operation().code() == proto::OPERATION_CODE_OK);
    for (const auto offset : {0, 15'000, 29'000, 30'000}) {
        proto::IngestDataRequest batch;
        batch.set_project_id("project-a");
        for (auto member : {"temperature", "pressure"}) {
            auto* point = batch.add_points();
            point->set_time(3'000'000 + offset);
            point->set_sequence_id(member);
            const bool temperature_active = offset < 15'000;
            const bool temperature_member = std::string(member) == "temperature";
            point->mutable_value()->set_double_value(temperature_active == temperature_member ? 20 : 10);
        }
        proto::IngestDataResponse observed;
        assert(service.ingestData(nullptr, &batch, &observed).ok());
        assert((observed.constraint_notification_result().message() ==
            "constraint result notification queued") == (offset == 30'000));
    }

    proto::SyncDerivedSeriesConfigsRequest derived_config;
    derived_config.set_project_id("project-a");
    auto* derived = derived_config.add_items();
    derived->set_derived_sequence_id("temperature-mean");
    derived->set_enabled(true);
    auto* average = derived->mutable_moving_average();
    average->set_sequence_id("temperature");
    average->set_window_ms(10'000);
    average->set_min_samples(2);
    assert(service.syncDerivedSeriesConfigs(nullptr, &derived_config, &synced).ok());
    assert(synced.operation().code() == proto::OPERATION_CODE_OK);
    proto::SyncConstraintsRequest difference;
    difference.set_project_id("project-a");
    difference.set_switch_revision(100);
    difference.add_remove_ids("temperature");
    difference.add_remove_ids("pressure");
    auto* item = difference.add_items();
    item->set_enabled(true);
    auto* atom = item->mutable_rule();
    atom->set_constraint_id("difference");
    atom->set_member_id("difference");
    atom->set_lower_bound(5);
    atom->set_lower_inclusive(false);
    atom->add_abnormal_postfix("id:difference");
    (*atom->mutable_variable_mapping())["x"] = "temperature";
    (*atom->mutable_variable_mapping())["m"] = "temperature-mean";
    auto* current = atom->add_terms();
    current->set_variable("x");
    current->set_coefficient(1);
    auto* baseline = atom->add_terms();
    baseline->set_variable("m");
    baseline->set_coefficient(-1);
    assert(service.syncConstraints(nullptr, &difference, &synced).ok());
    assert(synced.operation().code() == proto::OPERATION_CODE_OK);

    const core::Timestamp mean_start = 4'000'000;
    ingest(service, "temperature", mean_start, 70);
    ingest(service, "temperature", mean_start + 5000, 74);
    auto mean_result = ingest(service, "temperature", mean_start + 10000, 79);
    core::WindowQuery mean_query;
    mean_query.sequence_ids = {"temperature-mean"};
    const auto mean_data = window.queryWindowData("project-a", mean_query);
    const auto& means = mean_data.data.sequence_values.at("temperature-mean");
    assert(means.size() == 1);
    assert(means.front().time == mean_start + 10000);
    assert(std::get<double>(means.front().value) == 72);
    assert(mean_result.constraint_notification_result().message() == "constraint result notification queued");

    proto::SyncConstraintsRequest rollback;
    rollback.set_project_id("project-a");
    rollback.set_switch_revision(101);
    rollback.add_remove_ids("difference");
    assert(service.syncConstraints(nullptr, &rollback, &synced).ok());
    assert(synced.operation().code() == proto::OPERATION_CODE_OK);
    assert(service.syncConstraints(nullptr, &difference, &synced).ok());
    assert(synced.operation().code() != proto::OPERATION_CODE_OK);
    assert(registry.allEnabledConstraints("project-a").empty());

    std::cout << "continuous_constraint_state_test passed\n";
    return 0;
}
