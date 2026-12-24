#include "sfkg/timeseries/core/grpc/constraint_result_notification_executor.hpp"

#include <algorithm>
#include <cstdlib>
#include <iostream>
#include <utility>

#include "operation_helpers.hpp"

namespace sfkg::timeseries::core::grpc {
namespace {

std::size_t configuredCapacity() {
    constexpr std::size_t fallback = 1024;
    constexpr std::size_t maximum = 100000;
    const char* text = std::getenv(
        "SFKG_CONSTRAINT_NOTIFY_QUEUE_CAPACITY");
    if (text == nullptr || *text == '\0') {
        return fallback;
    }
    std::size_t value = 0;
    for (const char* cursor = text; *cursor != '\0'; ++cursor) {
        if (*cursor < '0' || *cursor > '9') {
            return fallback;
        }
        const auto digit = static_cast<std::size_t>(*cursor - '0');
        if (value > (maximum - digit) / 10) {
            return fallback;
        }
        value = value * 10 + digit;
    }
    return value == 0 ? fallback : value;
}

}  // namespace

ConstraintResultNotificationExecutor::ConstraintResultNotificationExecutor(
    ConstraintResultReceiverClient& receiver)
    : receiver_(receiver),
      capacity_(configuredCapacity()),
      worker_([this] { workerLoop(); }) {}

ConstraintResultNotificationExecutor::~ConstraintResultNotificationExecutor() {
    {
        std::lock_guard lock(mutex_);
        stopping_ = true;
    }
    condition_.notify_one();
    if (worker_.joinable()) {
        worker_.join();
    }
}

OperationResult ConstraintResultNotificationExecutor::tryEnqueue(
    const ProjectId& project_id,
    Timestamp check_time_ms,
    std::vector<std::string> violated_constraint_ids,
    std::vector<SequenceId> sequence_ids,
    pb::ConstraintTransition transition) {
    if (violated_constraint_ids.empty() &&
        transition.status() == pb::ConstraintTransition::UNSPECIFIED) {
        return internal::ok(0, "no constraint violations to notify");
    }

    std::lock_guard lock(mutex_);
    if (stopping_) {
        return internal::makeOperationResult(
            OperationCode::Unavailable,
            0,
            violated_constraint_ids.size(),
            "constraint notification executor is shutting down");
    }
    if (queue_.size() >= capacity_) {
        return internal::makeOperationResult(
            OperationCode::Unavailable,
            0,
            violated_constraint_ids.size(),
            "constraint notification queue is full; retry later");
    }
    queue_.push_back({
        project_id,
        check_time_ms,
        std::move(violated_constraint_ids),
        std::move(sequence_ids),
        std::move(transition)});
    condition_.notify_one();
    return internal::ok(
        queue_.back().violated_constraint_ids.size(),
        "constraint result notification queued");
}

OperationResult ConstraintResultNotificationExecutor::tryEnqueue(
    Timestamp check_time_ms,
    std::vector<std::string> violated_constraint_ids,
    std::vector<SequenceId> sequence_ids) {
    return tryEnqueue(
        "default",
        check_time_ms,
        std::move(violated_constraint_ids),
        std::move(sequence_ids));
}

void ConstraintResultNotificationExecutor::cancelPending(
    const ProjectId& project, const std::string& rule_set,
    const std::string& instance, const std::string& rule_id) {
    std::lock_guard lock(mutex_);
    queue_.erase(std::remove_if(queue_.begin(), queue_.end(), [&](const Event& event) {
        if (event.project_id != project) return false;
        if (!rule_set.empty()) {
            return event.transition.rule_set_id() == rule_set &&
                event.transition.rule_instance_id() == instance;
        }
        return std::find(event.violated_constraint_ids.begin(),
                         event.violated_constraint_ids.end(), rule_id)
            != event.violated_constraint_ids.end();
    }), queue_.end());
}

void ConstraintResultNotificationExecutor::workerLoop() {
    while (true) {
        Event event;
        {
            std::unique_lock lock(mutex_);
            condition_.wait(lock, [this] {
                return stopping_ || !queue_.empty();
            });
            if (queue_.empty()) {
                if (stopping_) {
                    return;
                }
                continue;
            }
            event = std::move(queue_.front());
            queue_.pop_front();
        }

        const auto result = receiver_.receiveConstraintResult(
            event.project_id,
            event.check_time_ms,
            event.violated_constraint_ids,
            event.sequence_ids,
            event.transition);
        if (result.code != OperationCode::Ok &&
            result.code != OperationCode::PartialSuccess) {
            std::cerr << "constraint result notification failed after enqueue: "
                      << result.message << '\n';
        }
    }
}

}  // namespace sfkg::timeseries::core::grpc
