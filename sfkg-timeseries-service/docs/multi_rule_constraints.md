# Service input for multiple constraint rules

The batch endpoint is `POST /api/timeseries/semantic/constraints/batch`. It creates the member constraints and sends the complete batch to Core in one `SyncConstraints` RPC.

## Named combination payload

Use top-level `ruleSetId` to name one logical boolean rule. Use a different value for each independent rule. Service derives `ruleInstanceId` automatically from each member's device (one rule instance per device), so callers never supply it.

When a member maps to a category with instances on several devices, Service expands it per device.
This is what happens for "one rule over all devices of a category": submit the category mapping and
Service materializes instance-level constraints for each device at save time.

Each item in `constraints` retains the usual constraint fields (`constraintId`, `constraintName`, `variableMapping`, `constraintExpression`, bounds, and `terms`) and may set `orGroupId`:

- Same non-empty `orGroupId` = OR alternatives.
- Different group IDs = AND clauses.
- Empty/missing `orGroupId` = singleton AND clause.

Example `(A OR B) AND C`:

```json
{
  "projectId": "project-1",
  "ruleSetId": "temperature-rule",
  "constraints": [
    {
      "constraintId": "A",
      "constraintName": "temperature below max",
      "constraintExpression": "x <= 80",
      "variableMapping": { "x": "seq-temperature" },
      "upperBound": 80,
      "terms": [{ "variable": "x", "coefficient": 1, "sampleOffset": 0, "aggregation": "SAMPLE" }],
      "orGroupId": "ab"
    },
    {
      "constraintId": "B",
      "constraintName": "temperature average below limit",
      "constraintExpression": "avg(x) <= 70",
      "variableMapping": { "x": "seq-temperature" },
      "upperBound": 70,
      "terms": [{ "variable": "x", "coefficient": 1, "sampleOffset": 0, "aggregation": "AVERAGE" }],
      "orGroupId": "ab"
    },
    {
      "constraintId": "C",
      "constraintName": "pressure below max",
      "constraintExpression": "y <= 100",
      "variableMapping": { "y": "seq-pressure" },
      "upperBound": 100,
      "terms": [{ "variable": "y", "coefficient": 1, "sampleOffset": 0, "aggregation": "SAMPLE" }]
    }
  ]
}
```

Encode `(D OR E) AND F` as another batch with a different `ruleSetId`. Do not put two independent rules under one `ruleSetId`; Core treats all members with the same rule identity as one combination.

## Validation and compatibility

- `projectId` is required and validated; `constraints` must contain at least one non-null member.
- Batch creation is **named-only**: top-level `ruleSetId` is required and each member keeps its own
  `orGroupId` (the legacy top-level `orGroupId` mode has been removed).
- Each member needs a non-empty expression, a non-empty `terms` list and valid variable mappings.
  Constraint IDs must be unique within the batch (after category materialization) and not conflict
  with saved constraints.
- `orGroupId` accepts letters, digits, `_`, `-`, and `.`.
- Members may map to a concrete `sequenceId` **or a category**. Category mappings are materialized
  at save time: Service writes one instance-level constraint per device (`constraintId` gets a
  `_<sequence>` suffix, `ruleInstanceId` is set to the device id) while `orGroupId` is kept as submitted.
  The whole batch is persisted and sent to Core in a single `SyncConstraints` call.
- A missing lower or upper bound may be supplied at the Service API. When synchronizing to Core, Service currently fills the missing side with a finite extreme value for the wire rule; this adapter value is not written back to the stored constraint.

Single-constraint `POST /api/timeseries/semantic/constraints` remains available and does not require the new identity fields.

## Result handling

Core calls `TimeseriesConstraintResultReceiverService.ReceiveConstraintResult` only for a rule-instance state transition: `VIOLATED` or `RECOVERED`. Service persists the check result, creates a local event on violation, and sets that event's `recoveredAt` on recovery using the incident ID. Stable repeated violation checks do not generate new events. This flow updates Service's local event data; it does not write KG nodes.

Relevant implementation and tests: `TimeseriesSemanticServiceImpl.createConstraintBatch`, `TimeseriesCoreGrpcClient`, `ConstraintResultReceiverGrpcService`, and `ConstraintOrGroupLargeScaleTests`.
