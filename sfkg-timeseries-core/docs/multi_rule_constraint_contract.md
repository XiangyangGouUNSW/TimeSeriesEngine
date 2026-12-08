# Multi-rule constraint contract (Service ↔ Core)

This note documents the rule identity, boolean grouping, and transition callback shared by the Service and Core modules. The protobuf contract is in `proto/timeseries_core.proto`; Service's matching copy is under `sfkg-timeseries-service/src/main/proto/timeseries_core.proto`.

## Rule identity and boolean meaning

Each independent logical rule is identified by `(project_id, rule_set_id, rule_instance_id)`. Give a different `rule_set_id` to each global rule, for example `rule-1` for `(A OR B) AND C` and `rule-2` for `(D OR E) AND F`. `rule_instance_id` distinguishes executions/instances of the same rule set; it may be empty when there is only one instance.

Within one identity:

- Rules with the same non-empty `or_group_id` are OR alternatives.
- Different OR groups are ANDed.
- An empty `or_group_id` makes that rule a singleton AND clause.

Thus `(A OR B) AND C` is encoded with A and B sharing `or_group_id: "ab"`, and C having an empty group or a different group. This is a rule-level/window-level boolean operation: each A/B/C is first evaluated as a complete constraint for the current window.

Do not reuse one `(rule_set_id, rule_instance_id)` for two independent global rules. Reusing it means their clauses are evaluated as one combination.

## Evaluation and notifications

Core evaluates the member constraints, groups them by rule identity and OR clause, then evaluates each identity independently. For a rule instance, it emits a `ConstraintTransition` only when its aggregate state changes:

- `VIOLATED`: the rule instance changed from satisfied to violated.
- `RECOVERED`: the same active incident returned to satisfied.

Repeated checks while the state is unchanged do not create repeated transition notifications. The callback carries `rule_set_id`, `rule_instance_id`, `incident_id`, `transition_id`, status, the violating constraint IDs, project, sequences, and check time. Recovery reuses the active `incident_id`; Service uses it to identify the event to recover.

Service records the result and creates or recovers its local constraint event. This callback path does not update KG nodes. Delivery retries are bounded; incident state is held in Core's in-memory state, so a Core restart does not restore active incidents from durable storage.

## Compatibility and configuration changes

- Existing constraints without `rule_set_id` continue through the legacy rule path.
- Legacy batch OR groups remain supported.
- New named combinations must provide `rule_set_id`; `rule_instance_id` without it is invalid.
- All members of a named combination must resolve to exactly one sequence mapping in Service. Category expansion to multiple sequence mappings is rejected for named combinations.
- Configuration members in one batch are synchronized to Core in one `SyncConstraints` RPC, so Core receives the complete combination together.

Service accepts the combination through `POST /api/timeseries/semantic/constraints/batch`; see the Service-side `docs/multi_rule_constraints.md` for the JSON contract and validation details.

## Where to continue

- Core grouping, state transitions, and callback construction: `src/grpc/timeseries_core_grpc_service.cpp` and `src/constraint_check_engine.cpp`.
- Core regression coverage: `tests/constraint_check_engine_test.cpp` and `tests/continuous_constraint_state_test.cpp`.
- Service input validation and atomic sync: `TimeseriesSemanticServiceImpl.createConstraintBatch` and `TimeseriesCoreGrpcClient.syncConstraintConfigs`.
- Service callback/event handling: `ConstraintResultReceiverGrpcService`.
- Service regression coverage: `ConstraintOrGroupLargeScaleTests`.

When changing protobuf fields, update both module proto copies and regenerate/build both modules. Keep the existing tests and an end-to-end Service/Core transition test aligned with any semantic change.
