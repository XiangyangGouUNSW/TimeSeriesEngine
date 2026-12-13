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

core::RuntimeConstraintConfig runtimeConstraint(
    const std::string& constraint_id,
    const std::string& sequence_id,
    const std::string& rule_instance_id,
    double lower_bound,
    double upper_bound) {
    core::ConstraintRule rule;
    rule.constraint_id = constraint_id;
    rule.project_id = "project-a";
    rule.rule_set_id = "temperature-rules";
    rule.rule_instance_id = rule_instance_id;
    rule.variable_mapping = {{"x", sequence_id}};
    rule.lower_bound = lower_bound;
    rule.upper_bound = upper_bound;
    rule.terms = {{"x", 1.0, 0}};

    return {rule, true, "project-a"};
}

void addSequenceValue(
    proto::AlignedSample* sample,
    const std::string& sequence_id,
    double value) {
    auto* aligned_value = sample->add_values();
    aligned_value->set_sequence_id(sequence_id);
    aligned_value->mutable_value()->set_double_value(value);
}

}  // namespace

int main() {
    core::RuntimeConfigRegistry registry;
    core::RuntimeConfigSnapshot<core::RuntimeInstanceConfig> instances;
    instances.project_id = "project-a";
    for (const auto* sequence_id : {"sequence-a", "sequence-b"}) {
        core::RuntimeInstanceConfig instance;
        instance.sequence_id = sequence_id;
        instance.data_source_id = "source";
        instance.external_sequence_id = sequence_id;
        instance.data_type = "double";
        instance.series_kind = core::SeriesKind::Continuous;
        instance.project_id = "project-a";
        instances.items.push_back(instance);
    }
    assert(registry.replaceInstanceConfigs(instances).code ==
        core::OperationCode::Ok);

    core::RuntimeConfigSnapshot<core::RuntimeConstraintConfig> constraints;
    constraints.project_id = "project-a";
    constraints.items = {
        runtimeConstraint("constraint-a", "sequence-a", "instance-a", 0.0, 5.0),
        runtimeConstraint("constraint-b", "sequence-b", "instance-b", 20.0, 30.0)};
    assert(registry.replaceConstraints(constraints).code ==
        core::OperationCode::Ok);

    core::IngestService ingest_service(registry);
    core::internal::TaosClient taos;
    core::StorageService storage(taos);
    core::WindowService window;
    core::AlignmentService alignment(registry);
    core::StatisticsService statistics;
    core::ConstraintCheckEngine constraint_engine;
    core::HistoryQueryService history(registry, taos);
    core_grpc::ConstraintResultReceiverClient receiver("");
    core_grpc::TimeseriesCoreGrpcService service(
        ingest_service,
        storage,
        window,
        alignment,
        statistics,
        constraint_engine,
        history,
        registry,
        receiver);

    proto::CheckConstraintsRequest request;
    request.set_project_id("project-a");
    auto* scope = request.add_rule_set_instances();
    scope->set_rule_set_id("temperature-rules");
    scope->set_rule_instance_id("instance-a");
    auto* sample = request.mutable_aligned_data()->add_samples();
    sample->set_time(1);
    addSequenceValue(sample, "sequence-a", 10.0);
    addSequenceValue(sample, "sequence-b", 10.0);

    proto::CheckConstraintsResponse response;
    assert(service.checkConstraints(nullptr, &request, &response).ok());
    assert(response.operation().code() == proto::OPERATION_CODE_OK);
    assert(!response.satisfied());
    assert(response.evaluated_count() == 1);
    assert(response.violations_size() == 1);
    assert(response.violations(0).constraint_id() == "constraint-a");
    assert(response.rule_set_instances_size() == 1);
    assert(response.rule_set_instances(0).rule_set_id() == "temperature-rules");
    assert(response.rule_set_instances(0).rule_instance_id() == "instance-a");

    request.mutable_rule_set_instances(0)->set_rule_instance_id("missing-instance");
    response.Clear();
    assert(service.checkConstraints(nullptr, &request, &response).ok());
    assert(response.operation().code() == proto::OPERATION_CODE_FAILED_PRECONDITION);
    assert(response.violations_size() == 0);

    std::cout << "check_constraints_scope_test passed\n";
    return 0;
}
