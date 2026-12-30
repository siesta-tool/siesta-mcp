# SeQL: the pattern language of Siesta

A pattern describes behaviour inside one trace, like a regular expression over activities. It
is used by `siesta_detect_pattern` (which traces match), `siesta_pattern_statistics` (counts and
durations of its activity pairs) and `siesta_explore_next` (what follows it).

## Elements

| Pattern | Matches traces where |
|---|---|
| `A B` | B occurs after A; **any events may occur in between** |
| `A B C` | A, then later B, then later C |
| `A B* C` | B occurs any number of times (also none) between A and C |
| `A B+ C` | B occurs at least once |
| `A B? C` | B occurs at most once |
| `A (B\|\|C) D` | B or C, then D |
| `A !B C` | no B between A and C (`^B` is the same) |
| `A !(B\|\|C) D` | neither B nor C between A and D |

Activity names are written as they are stored (see `siesta_describe_log`). Quote names that
contain spaces or symbols: `"Create order" "Send invoice"`.

## Attribute conditions

Conditions go in brackets after an activity; several are separated by commas:

- `placed[channel="web"] shipped`: the placed event has channel web
- `pay[amount>="100"]`, operators `=`, `!=`, `<`, `<=`, `>`, `>=`; values in double quotes.
  Comparisons are numeric when both sides are numbers, otherwise they compare the text (which
  orders ISO 8601 dates correctly)
- `placed[channel="web", region!="EU"] shipped`

## Variables

`$k` binds a value at its first use and compares later events with it:

- `A[resource=$1] B[resource=$1]`: A and B done by the same resource
- `A[resource=$1] B[resource!=$1]`: by different resources (four-eyes principle)
- `A[position=$1] B[position=$1+2]`: B exactly two events after A
- `A[x=$1] B[y>=$1+5]`: B's y at least A's x plus 5

The first occurrence of a variable must be a plain binding (`attr=$k`) on a positive (not
negated) activity.

## Recipes

| Question | Pattern |
|---|---|
| Paid but never shipped afterwards? | detect `paid`, then compare with `paid shipped` |
| Shipped without being packed in between | `paid !packed shipped` |
| Rework: approval repeated | `approve approve` |
| Escalated then resolved | `escalate resolve` |
| Same person created and approved (segregation of duties) | `create[resource=$1] approve[resource=$1]` |
| Directly consecutive events | `A[position=$1] B[position=$1+1]` |

**Note.** Detection answers "does the trace contain this behaviour?", not "does every
occurrence follow the rule?". For rules over all occurrences ("every paid is followed by
shipped"), use `siesta_mine_constraints` (e.g. `response(paid, shipped)` with its support and
confidence).
