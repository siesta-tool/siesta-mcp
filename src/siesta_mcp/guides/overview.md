# Siesta for agents

Siesta indexes **event logs** and answers questions about the processes behind them, at scale
(Apache Spark). An event log is any data whose rows are events with a **trace id** (the case: an
order, a ticket, a patient, a machine run), an **activity** (what happened) and a **timestamp**.
Further columns become **attributes** (e.g. channel, resource, cost).

## Workflow

1. **Find the log.** `siesta_list_logs`. No suitable log? Load one with `siesta_index_log`
   (CSV, XES or JSON; map the trace id, activity and timestamp columns), or create a synthetic
   one with `siesta_generate_log`.
2. **Understand it.** `siesta_describe_log` returns the counts, the time span, the exact
   activity names and the attribute keys with example values. Every later call must use these
   exact names.
3. **Ask.** Pick the tool that matches the question:

| Question | Tool |
|---|---|
| Which cases did X then Y (without Z)? Does a rule hold? | `siesta_detect_pattern` |
| How long from X to Y, how often? (instant) | `siesta_pattern_statistics` |
| What usually happens after X? | `siesta_explore_next` |
| What rules does the process follow? | `siesta_mine_constraints` |
| Where is time lost? | `siesta_find_bottlenecks`, then `siesta_temporal_deviations` |
| How long do activities or cases take? | `siesta_activity_durations` |
| Is there rework? | `siesta_detect_loops` |
| Which transitions exist, which are rare? | `siesta_directly_follows` |
| Which attribute values are anomalous? | `siesta_attribute_deviations` |
| What distinguishes failed from successful cases? | `siesta_compare_groups` |
| What does the process look like? | `siesta_discover_process_model` |
| Anything else (counts, one trace's events, paging) | `siesta_run_sql` |

4. **Automate.** A finding worth watching becomes a pipeline (`siesta_pipeline_operators`,
   `siesta_validate_pipeline`, `siesta_save_pipeline`, `siesta_run_pipeline`), which can run on a
   schedule or when new events arrive and raise alerts (`siesta_list_alerts`).

## Conventions

- **Durations** are in seconds; **supports** are shares of traces between 0 and 1.
- **Positions** count the events of a trace from 0.
- **Long requests run as Siesta tasks.** A tool waits for its task for a few minutes and reports
  progress. If the task takes longer, the tool returns `status: "pending"` with a `pid`:
  call `siesta_check_task` with it (and `wait_seconds`) to get the result, or
  `siesta_cancel_task` to stop it.
- **Results are bounded.** Tables come with `total_rows` and `truncated`. Narrow the request
  (thresholds, `top_k`, `max_rows`) or use `siesta_run_sql` rather than assuming you saw
  everything.
- **Incremental work.** Indexing a file into an existing log adds its events; mining only
  re-mines traces that changed. Repeating a request is cheap.
- **Namespaces** group logs (default `siesta`). Most tools take an optional `namespace`.

## Good first analysis of an unknown log

`siesta_describe_log` → `siesta_discover_process_model` (image, `noise_threshold` 0.2 for messy
logs) → `siesta_find_bottlenecks` → `siesta_detect_loops` → `siesta_mine_constraints`
(support ≥ 0.5 gives the backbone of the process). Then form hypotheses and test them with
`siesta_detect_pattern` and `siesta_compare_groups`.
