# Reactive Completion Model — RKU registry 0.8.0

**Date:** 2026-12-13 · **Runtime:** RxJS 7.8.2 · **Scope:** all 36 reviewed RKUs through OP-06. This is a semantic-registry migration before OP-07, not a new operator batch or a new CF milestone.

## Intuition: Reactive Decision Sufficiency

A reactive decision becomes justified when observed evidence is sufficient to establish its outcome within the specified observation scope. A next provides a value; normal complete rules out later next notifications from that connection. Completion can establish finality, absence, uniqueness, no counterexample, exhaustion of a combination, readiness for the next computation, or a lifecycle transition. These are distinct from error and cancellation. Normal completion of a local bounded observation does not imply completion or success of the original producer or all business work.

## Four dimensions

| ID | Question |
| --- | --- |
| completion.origin | Which connection provides the completion event? |
| completion.condition | Under what event/state condition does it matter? |
| completion.action | Which action does that completion enable? |
| completion.knowledge | What new information is established? |

The [dimension registry](../knowledge/dimensions.json) is the sole provisional categorical-value authority. Preserve the existing termination.completionPolicy: it specifies normal output termination, whereas completion.* describe responses to incoming completion events. No replacement of the existing aggregation or selection axes.

### Model and limitations

```text
(origin, complete, state) -> (state', actions)
knowledge = justified conclusion from event + remembered state
```

Each scalar vector uses an exact categorical profile for retrieval, within the record's declared parameterization. For multiple origins, a compound category identifies the relationship; the per-record qualification preserves which event enables which action. These are **not** four freely composable independent transition rules. For exact multi-event and parameter-variant reasoning use the behavioral contract and ROB-SN/Mealy model. A future profile may extend the categorical vocabulary. Do not infer a complete event from unsubscribe or error, or a notifier next from a notifier complete. `not-classified` means unreviewed dimension; `notApplicable` means irrelevant, not negative evidence. All 36 existing profiles have explicit values.

### Illustrations

- reduce: incoming data completion releases initialized accumulated state; empty unseeded input completes without next. scan only forwards completion.
- single: the first match is provisional; a second refutes uniqueness immediately; completion confirms a sole candidate or proves absence.
- concatMap: inner completion advances queued work; outer completion stops arrivals but does not terminate outstanding work. Output completes after admitted work drains.
- takeUntil: a notifier complete is not a notifier next. Data completion ends output and releases control; notifier completion without next does not stop data.
- sequenceEqual: preserve the known RxJS 7.8.2 false-positive limitation. Completion supplies comparison evidence, not an unconditional equality proof.
- zip (future OP/SRC review, not included in the 36 canonical records): input completion marks that input closed. A completed input's remaining buffer can still form tuples. Output completes when any completed input has an empty buffer; no further tuple is possible. This illustrates why a full condition must include both the lifecycle event and queue state. See the pinned [zip source](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/zip.ts).

## Classification of all reviewed RKUs

| Operator | Origin | Condition | Action | Knowledge |
| --- | --- | --- | --- | --- |
| `mergeMap` | `outer-and-inner` | `inner-completion-or-outer-completion-with-drain-check` | `release-capacity-and-check-drain` | `work-finished-or-outer-ended` |
| `switchMap` | `outer-and-inner` | `inner-completion-or-outer-completion-with-drain-check` | `clear-active-inner-and-check-drain` | `work-finished-or-outer-ended` |
| `concatMap` | `outer-and-inner` | `inner-completion-or-outer-completion-with-drain-check` | `advance-queue-and-check-drain` | `work-finished-or-outer-ended` |
| `exhaustMap` | `outer-and-inner` | `inner-completion-or-outer-completion-with-drain-check` | `reopen-admission-and-check-drain` | `work-finished-or-outer-ended` |
| `scan` | `data-source` | `source-completes` | `propagate` | `end-of-input` |
| `reduce` | `data-source` | `source-completes` | `emit-final-if-present-and-complete` | `final-aggregate` |
| `map` | `data-source` | `source-completes` | `propagate` | `end-of-input` |
| `filter` | `data-source` | `source-completes` | `propagate` | `end-of-input` |
| `tap` | `data-source` | `source-completes` | `observe-and-propagate` | `end-of-input` |
| `ignoreElements` | `data-source` | `source-completes` | `propagate` | `end-of-input` |
| `finalize` | `data-source` | `source-completes` | `propagate-and-teardown-cleanup` | `end-of-input` |
| `take` | `data-source` | `source-completes` | `propagate` | `end-of-input` |
| `takeLast` | `data-source` | `source-completes` | `emit-retained-suffix-and-complete` | `final-suffix` |
| `takeUntil` | `data-and-control` | `data-completes-control-completion-ignored` | `propagate-and-release-control` | `data-ended-not-control-trigger` |
| `takeWhile` | `data-source` | `source-completes` | `propagate` | `end-of-input` |
| `first` | `data-source` | `source-completes-without-required-result` | `error-on-absence` | `absence-of-match` |
| `skip` | `data-source` | `source-completes` | `propagate` | `end-of-input` |
| `skipLast` | `data-source` | `source-completes` | `discard-retained-suffix-and-complete` | `excluded-suffix` |
| `skipUntil` | `data-and-control` | `data-completes-control-completion-ignored` | `propagate-and-release-control` | `data-ended-not-control-trigger` |
| `skipWhile` | `data-source` | `source-completes` | `propagate` | `end-of-input` |
| `elementAt` | `data-source` | `source-completes-without-required-result` | `error-on-absence` | `absence-of-position` |
| `distinct` | `data-source` | `source-completes` | `propagate` | `end-of-input` |
| `distinctUntilChanged` | `data-source` | `source-completes` | `propagate` | `end-of-input` |
| `distinctUntilKeyChanged` | `data-source` | `source-completes` | `propagate` | `end-of-input` |
| `pairwise` | `data-source` | `source-completes` | `propagate` | `end-of-input` |
| `sequenceEqual` | `multiple-data-sources` | `input-completion-and-peer-state` | `mark-completed-and-evaluate-when-both-complete` | `sequence-comparison-evidence` |
| `find` | `data-source` | `source-completes-without-required-result` | `emit-undefined-and-complete` | `absence-of-match` |
| `findIndex` | `data-source` | `source-completes-without-required-result` | `emit-minus-one-and-complete` | `absence-of-match` |
| `last` | `data-source` | `source-completes` | `emit-last-or-error` | `final-match-or-absence` |
| `single` | `data-source` | `source-completes` | `emit-unique-or-error` | `uniqueness-or-absence` |
| `isEmpty` | `data-source` | `source-completes-without-next` | `emit-true-and-complete` | `empty-sequence` |
| `count` | `data-source` | `source-completes` | `emit-final-and-complete` | `final-aggregate` |
| `min` | `data-source` | `source-completes` | `emit-final-if-present-and-complete` | `final-aggregate` |
| `max` | `data-source` | `source-completes` | `emit-final-if-present-and-complete` | `final-aggregate` |
| `every` | `data-source` | `source-completes-without-counterexample` | `emit-true-and-complete` | `no-counterexample` |
| `toArray` | `data-source` | `source-completes` | `emit-final-and-complete` | `final-aggregate` |

The exact qualifications are stored in each canonical [RKU](../knowledge/rkus.json). Ordinary forwarding is intentional, not missing knowledge; e.g. map's action is propagate and its knowledge is end-of-input. finalize's registered cleanup also runs after error and cancellation. No new behavior or operator implementation is introduced. Earlier vector dimensions remain unchanged. The original semantic template snapshot (72f7fafdb9cb069f4dcb3103d902d5d92ded4aee) is superseded for the migrated records by the [updated template](https://github.com/hansschenker/rxjs-ops/blob/85c8649876f50bce1304187245bea064693fd314/templates/operator-semantic-template.md) (dbd24d38179a4a2bbf1fbb4547c41c7d0fdc5193); the graph and profile snapshots are unchanged.

## Retrieval examples

```json
{"query":"","constraints":{"completion.knowledge":"final-aggregate"}}
```

Returns the reviewed aggregate candidates; not a unique selection. Add aggregation.operation, initialization, result shape or empty outcome to disambiguate.

```json
{"query":"","constraints":{"completion.origin":"outer-and-inner","completion.action":"advance-queue-and-check-drain"}}
```

Selects concatMap within the reviewed corpus. For exact behavioral verification, also inspect queue and lifetime constraints.

## Verification and delivery

Registry integrity, preservation of all earlier vector values, and exact completion-constraint retrieval are checked before commit. Native tests exercise completion versus cancellation/error, inner/outer progression, and ignored control completion. Existing runtime checks remain in place, including the sequenceEqual characterization. The 36 human-readable cards will include a separately generated four-field completion profile without changing their ten-field technology-neutral table. CI results are recorded below when available. Coverage remains 36/114 reviewed pipeable names; OP-07 is next; complete OP-xx before SO-xx.

Contributors: Hans Schenker and ChatGPT (OpenAI).

## Verified delivery — 2026-12-13

**RCM verification (2026-12-13):** [Native CI](https://github.com/hansschenker/rxjs-rag/actions/runs/49071220386) passed eight retrieval suites, 57/57 RxJS runtime tests (four new RCM tests), and source TypeScript typecheck. All 36 records classified, all 27 previous dimension values preserved. [36 synchronized cards](https://github.com/hansschenker/rxjs-rku/commit/01ff7bce63bb5f034ddc50d2dde3b2d1f2fd6a5c) pin the exact canonical JSON blob cd5ee97f42a9f2b9ca428286ebdb28121eed606c and present a separate four-field completion section. [Catalog CI](https://github.com/hansschenker/rxjs-rku/actions/runs/49071259945): navigation tests and VitePress production build passed. Pages deployment blocked by the existing unconfigured Pages site (Configure Pages returned Not Found). No operator coverage change; OP-07 remains next.

The four native tests cover scoped finality (including take(2) over a still-live producer), error and cancellation without aggregate release, outer/inner queue progression, notifier completion without next, and completion hook versus teardown cleanup. Passing these scoped tests is not a proof of arbitrary multi-origin/reentrant behavior. All 144 new assignments were checked for exact retrieval and valid registry values. No new operator or upstream implementation was added.
