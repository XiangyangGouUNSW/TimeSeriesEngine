#pragma once

#include <cmath>
#include <cstddef>
#include <string>

#include "sfkg/timeseries/core/types.hpp"

namespace sfkg::timeseries::core::internal {

inline std::string constraintInstanceKey(const ConstraintRule& rule) {
    if (!rule.abnormal_postfix.empty() && rule.rule_set_id.empty()) {
        return "independent:" + rule.constraint_id;
    }
    // A length prefix avoids collisions even if IDs contain separators.
    return std::to_string(rule.rule_set_id.size()) + ":" +
        rule.rule_set_id + rule.rule_instance_id;
}

inline std::string constraintClauseKey(const ConstraintRule& rule) {
    const auto instance = constraintInstanceKey(rule);
    return std::to_string(instance.size()) + ":" + instance +
        (rule.or_group_id.empty()
            ? "s" + rule.constraint_id
            : "g" + rule.or_group_id);
}

// Three-valued evaluation: a missing member remains unknown unless a known
// operand is sufficient to determine the result.
template <typename Lookup>
std::optional<bool> evaluateAbnormalCondition(
    const std::vector<std::string>& tokens, Lookup lookup) {
    std::vector<std::optional<bool>> stack;
    for (const auto& token : tokens) {
        if (token.rfind("id:", 0) == 0) {
            stack.push_back(lookup(token.substr(3)));
        } else if (token == "Not" && !stack.empty()) {
            if (stack.back()) stack.back() = !*stack.back();
        } else if ((token == "And" || token == "Or") && stack.size() >= 2) {
            const auto rhs = stack.back();
            stack.pop_back();
            const auto lhs = stack.back();
            const bool decisive = token == "Or";
            if (lhs == decisive || rhs == decisive) stack.back() = decisive;
            else if (lhs && rhs) stack.back() = !decisive;
            else stack.back().reset();
        } else {
            return std::nullopt;
        }
    }
    return stack.size() == 1 ? stack.back() : std::nullopt;
}

enum class ConstraintRuleKind {
    Sample,
    WindowAggregate
};

struct ConstraintRuleProperties {
    ConstraintRuleKind kind{ConstraintRuleKind::Sample};
    std::size_t maximum_sample_offset{0};
};

inline bool requiresRawWindow(const ConstraintTerm& term) {
    return term.window_ms != 0 || term.aggregation == ConstraintAggregation::Rate ||
           term.aggregation == ConstraintAggregation::Latest;
}

inline bool isWindowAggregation(ConstraintAggregation aggregation) {
    switch (aggregation) {
        case ConstraintAggregation::Sample:
            return false;
        case ConstraintAggregation::Average:
        case ConstraintAggregation::Maximum:
        case ConstraintAggregation::Minimum:
        case ConstraintAggregation::Count:
        case ConstraintAggregation::Rate:
        case ConstraintAggregation::Latest:
            return true;
    }
    return false;
}

inline bool validConstraintAggregation(ConstraintAggregation aggregation) {
    switch (aggregation) {
        case ConstraintAggregation::Sample:
        case ConstraintAggregation::Average:
        case ConstraintAggregation::Maximum:
        case ConstraintAggregation::Minimum:
        case ConstraintAggregation::Count:
        case ConstraintAggregation::Rate:
        case ConstraintAggregation::Latest:
            return true;
    }
    return false;
}

inline bool validateConstraintRule(
    const ConstraintRule& rule,
    ConstraintRuleProperties* properties,
    std::string* error) {
    if (rule.constraint_id.empty()) {
        *error = "constraint_id must not be empty";
        return false;
    }
    if (rule.rule_set_id.empty() && !rule.rule_instance_id.empty()) {
        *error = "rule_instance_id requires rule_set_id";
        return false;
    }
    if (!rule.lower_bound && !rule.upper_bound) {
        *error = "constraint must contain a lower or upper bound";
        return false;
    }
    if ((rule.lower_bound && !std::isfinite(*rule.lower_bound)) ||
        (rule.upper_bound && !std::isfinite(*rule.upper_bound)) ||
        (rule.lower_bound && rule.upper_bound &&
         (*rule.lower_bound > *rule.upper_bound ||
          (*rule.lower_bound == *rule.upper_bound &&
           (!rule.lower_inclusive || !rule.upper_inclusive))))) {
        *error = "constraint bounds must define a finite, non-empty interval";
        return false;
    }
    if (!rule.abnormal_postfix.empty()) {
        std::size_t depth = 0;
        for (const auto& token : rule.abnormal_postfix) {
            if (token.rfind("id:", 0) == 0 && token.size() > 3) ++depth;
            else if (token == "Not" && depth >= 1) continue;
            else if ((token == "And" || token == "Or") && depth >= 2) --depth;
            else { *error = "invalid abnormal condition"; return false; }
        }
        if (depth != 1 || rule.member_id.empty() || rule.duration_ms < 0 || rule.cooldown_ms < 0) {
            *error = "invalid abnormal rule configuration";
            return false;
        }
    }
    if (rule.variable_mapping.empty() || rule.terms.empty()) {
        *error = "constraint mappings and terms must not be empty";
        return false;
    }

    bool has_sample_term = false;
    bool has_aggregate_term = false;
    std::size_t previous_offset = 0;
    bool first_sample_term = true;
    for (const auto& term : rule.terms) {
        if (term.variable.empty() || !std::isfinite(term.coefficient)) {
            *error =
                "constraint terms must contain a variable and finite coefficient";
            return false;
        }
        if (term.window_ms < 0 || (term.window_ms && term.aggregation == ConstraintAggregation::Sample)) {
            *error = "window_ms must be nonnegative and only applies to aggregates";
            return false;
        }
        if (!validConstraintAggregation(term.aggregation)) {
            *error = "constraint term has an unknown aggregation";
            return false;
        }
        if (rule.variable_mapping.find(term.variable) ==
            rule.variable_mapping.end()) {
            *error = "constraint term has no variable mapping: " +
                term.variable;
            return false;
        }

        if (isWindowAggregation(term.aggregation)) {
            has_aggregate_term = true;
            if (term.sample_offset != 0) {
                *error =
                    "window aggregate constraint terms must use sample_offset zero";
                return false;
            }
            continue;
        }

        has_sample_term = true;
        if ((first_sample_term && term.sample_offset != 0) ||
            (!first_sample_term && term.sample_offset < previous_offset)) {
            *error =
                "constraint offsets must start at zero and be nondecreasing";
            return false;
        }
        first_sample_term = false;
        previous_offset = term.sample_offset;
    }

    if (has_sample_term && has_aggregate_term) {
        *error =
            "sample and window aggregate terms must not be mixed in one rule";
        return false;
    }

    if (properties != nullptr) {
        properties->kind = has_aggregate_term
            ? ConstraintRuleKind::WindowAggregate
            : ConstraintRuleKind::Sample;
        properties->maximum_sample_offset = has_sample_term
            ? previous_offset
            : 0;
    }
    return true;
}

}  // namespace sfkg::timeseries::core::internal
