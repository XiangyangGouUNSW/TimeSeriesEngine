# Service input for multiple constraint rules

The batch endpoint is `POST /api/timeseries/semantic/constraints/batch`. It creates the member constraints and sends the complete batch to Core in one `SyncConstraints` RPC.

## Named combination payload

Use top-level `ruleSetId` to name one logical boolean rule. Use a different value for each independent rule. `ruleInstanceId` is optional and separates instances of the same rule set (for example, one rule applied to different lines). A non-empty `ruleInstanceId` requires `ruleSetId`.

Each item in `constraints` retains the usual constraint fields (`constraintId`, `constraintName`, `variableMapping`, `constraintExpression`, bounds, and `terms`) and may set `orGroupId`:

- Same non-empty `orGroupId` = OR alternatives.
- Different group IDs = AND clauses.
- Empty/missing `orGroupId` = singleton AND clause.

Example `(A OR B) AND C`:

```json
{
  "projectId": "project-1",
  "ruleSetId": "temperature-rule",
  "ruleInstanceId": "line-1",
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
- In named mode (`ruleSetId` set), each member's `orGroupId` is preserved. In legacy batch mode, omit `ruleSetId` and provide a top-level `orGroupId`; that ID is assigned to every member, preserving the old single-OR-group behavior.
- `ruleInstanceId` without `ruleSetId` is rejected.
- Each member needs a non-empty expression, a non-empty `terms` list, valid variable mappings, and exactly matching `terms[].variable` and `variableMapping` keys. Constraint IDs and names must be unique within the batch and not conflict with saved constraints.
- `orGroupId` accepts letters, digits, `_`, `-`, and `.`.
- A named combination member must expand to exactly one sequence mapping. Category-driven expansion to multiple sequences is currently unsupported for named combinations; submit concrete sequence mappings.
- A missing lower or upper bound may be supplied at the Service API. When synchronizing to Core, Service currently fills the missing side with a finite extreme value for the wire rule; this adapter value is not written back to the stored constraint.

Single-constraint `POST /api/timeseries/semantic/constraints` remains available and does not require the new identity fields.

## Result handling

Core calls `TimeseriesConstraintResultReceiverService.ReceiveConstraintResult` only for a rule-instance state transition: `VIOLATED` or `RECOVERED`. Service persists the check result, creates a local event on violation, and sets that event's `recoveredAt` on recovery using the incident ID. Stable repeated violation checks do not generate new events. This flow updates Service's local event data; it does not write KG nodes.

Relevant implementation and tests: `TimeseriesSemanticServiceImpl.createConstraintBatch`, `TimeseriesCoreGrpcClient`, `ConstraintResultReceiverGrpcService`, and `ConstraintOrGroupLargeScaleTests`.
