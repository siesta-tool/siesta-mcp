# Pipelines

A pipeline chains Siesta's methods into a graph that runs on demand or on **triggers**, and
turns findings into **alerts** or deliveries. Build one when a question should be answered
again and again: "tell me when a new bottleneck appears in orders".

## Parts of a definition

```json
{
  "name": "Orders watch",
  "description": "Hourly bottleneck check",
  "enabled": true,
  "triggers": [...],
  "nodes": [{"id": "...", "operator": "...", "params": {...}}],
  "edges": [...]
}
```

- **Nodes** are operators from `siesta_pipeline_operators`. The categories are: `source.log`,
  queries, `mining.run`, `analyser.*`, conditions (`condition.threshold`, `condition.change`)
  and sinks (`sink.result`, `sink.webhook`, `sink.kafka`). Their `params` are those of the
  method's tool, e.g. `{"top_k": 10}` for `analyser.bottlenecks`. The log comes from an edge
  from `source.log`, not from params.
- **Edges** connect an output port to an input port: `{"from": "bn.table", "to": "slow.input"}`.
  - A **binding** edge fills a parameter of a later step from a result:
    `{"from": "bn.table", "to": "td.param:activity_pairs", "bind": {"as": "pairs", "columns":
    ["source", "target"], "order_by": "impact_score", "limit": 10}}`.
  - An **ordering** edge only waits: `{"from": "a", "to": "b", "kind": "after"}`.
- **Triggers** start the pipeline without a request:
  - `{"id": "hourly", "type": "schedule", "cron": "0 * * * *"}` (UTC), or `"interval_seconds": 600`
  - `{"id": "new", "type": "data", "log_name": "orders", "min_new_events": 100, "debounce_seconds": 60}`
  - `{"id": "after", "type": "pipeline", "pipeline_id": "<id>", "on": ["completed"]}`: when another
    pipeline completed (or `failed`, or `alerted`)

  Without triggers, a pipeline only runs through `siesta_run_pipeline`.

## Example

Mine the orders log, find rare rules among the mined constraints, test the slowest transitions
for timing differences between channels, and post an alert when there are bottlenecks:

```json
{
  "name": "Orders watch",
  "triggers": [{"id": "hourly", "type": "schedule", "cron": "0 * * * *"}],
  "nodes": [
    {"id": "src",  "operator": "source.log", "params": {"log_name": "orders"}},
    {"id": "mine", "operator": "mining.run", "params": {"categories": ["ordered"]}},
    {"id": "rare", "operator": "analyser.rare_rules", "params": {"support_threshold": 0.05}},
    {"id": "bn",   "operator": "analyser.bottlenecks"},
    {"id": "td",   "operator": "analyser.temporal_deviations",
     "params": {"separating_key": "channel", "separating_groups": [["web"]]}},
    {"id": "slow", "operator": "condition.threshold",
     "params": {"metric": {"agg": "count", "where": [{"column": "is_bottleneck", "op": "eq", "value": true}]},
                "op": ">=", "value": 1, "severity": "warning", "message": "{value} bottleneck(s) in orders"}},
    {"id": "hook", "operator": "sink.webhook", "params": {"url": "https://example.org/hooks/siesta"}},
    {"id": "keep", "operator": "sink.result", "params": {"name": "insights"}}
  ],
  "edges": [
    {"from": "src.log", "to": "mine.log"}, {"from": "src.log", "to": "rare.log"},
    {"from": "src.log", "to": "bn.log"},   {"from": "src.log", "to": "td.log"},
    {"from": "mine.constraints", "to": "rare.constraints"},
    {"from": "bn.table", "to": "td.param:activity_pairs",
     "bind": {"as": "pairs", "columns": ["source", "target"], "order_by": "impact_score", "limit": 10}},
    {"from": "bn.table", "to": "slow.input"}, {"from": "slow.alert", "to": "hook.input"},
    {"from": "rare.table", "to": "keep.input"}, {"from": "td.table", "to": "keep.input"}
  ]
}
```

## Workflow

1. `siesta_pipeline_operators`: the catalog. Then call it with `operator_ids` for the parameters
   and ports of the operators you use.
2. `siesta_validate_pipeline`: fix every reported error (each names its node, edge or trigger).
3. `siesta_run_pipeline` with `definition` to try it once without storing it.
4. `siesta_save_pipeline` to store it. To update it later, pass the `version` you read.
5. `siesta_list_alerts` and `siesta_acknowledge_alert` for the alerts.

## Rules

- The graph must have no cycles, and each input must take a result of the right type.
- Sinks act for real: a webhook posts, and Kafka publishes. Webhook hosts must be allowed by
  Siesta's `webhook_allowed_hosts` setting.
- A condition alerts when it becomes true (`"notify": "on_change"`, the default) or on every run
  (`"every_run"`). Steps after a condition's `alert` output are skipped when it does not fire.
- A failed step skips the steps after it. With `"on_error": "continue"` on the node, the other
  branches go on.
