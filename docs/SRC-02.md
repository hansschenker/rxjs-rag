# SRC-02 — Event, Callback and Resource Adapters

RxJS 7.8.2 · Registry 0.26.0 · 26 December 2026

## What does a second connection start?

Two dashboard panels need sensor readings. They can follow live changes, request a single reading or each open a session for the duration of a sequence. The choice determines what the panels share and what closing one panel actually stops.

| Teaching card | What flows | What a second connection does |
| --- | --- | --- |
| [fromEvent](https://github.com/hansschenker/rxjs-rku/blob/main/cards/source-fromEvent.md) | Each event with the chosen name | Registers another handler on the live target |
| [fromEventPattern](https://github.com/hansschenker/rxjs-rku/blob/main/cards/source-fromEventPattern.md) | Each invocation of a custom handler | Calls the supplied registration function again |
| [bindCallback](https://github.com/hansschenker/rxjs-rku/blob/main/cards/source-bindCallback.md) | One successful result, then completion | Joins the same invocation or receives its retained result |
| [bindNodeCallback](https://github.com/hansschenker/rxjs-rku/blob/main/cards/source-bindNodeCallback.md) | One successful result or a reported error | Joins the same invocation or receives its retained outcome |
| [using](https://github.com/hansschenker/rxjs-rku/blob/main/cards/source-using.md) | Values and terminal signals from the selected source | Runs both factories again, with its own teardown |

## Live events

[fromEvent](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/fromEvent.ts#L261-L300) checks DOM, Node and `on/off` registration pairs in that order. An array-like collection gets one listener per entry, including duplicates. An empty collection completes immediately. The host sets event time. A DOM `once` option removes the listener after one event but leaves the RxJS connection open. Use `take(1)` when the consumer should also complete.

[fromEventPattern](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/fromEventPattern.ts#L138-L151) passes the original handler and registration token to the supplied remover. Without a remover, closing stops delivery but can leave the handler registered. Even a function-valued token stays unused.

Both adapters preserve one argument and group several into one array. With no arguments, `fromEvent` emits `undefined` and `fromEventPattern` emits `[]`. The optional [result selector](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/util/mapOneOrManyArgs.ts#L6-L16) spreads any array, including one array supplied as a single argument.

## One result per invocation

Both callback adapters return a function. Calling `read()` creates a description. The first connection to that description starts the operation. Two panels connected to the same `reading$ = read()` share one execution. Calling `read()` again creates a separate one. Closing every connection can leave an operation running and its eventual result available to a later consumer.

The [shared implementation](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/bindCallbackInternals.ts#L28-L116) uses an `AsyncSubject` per invocation. A scheduler can defer both activation and delivery. Cancellation before scheduled activation can prevent the start. Once started, the adapter ignores an abort function returned by the operation.

- **Success.** If the operation reports 1 and 2 before returning normally, consumers receive 2 and completion. If it first reports after returning, the first success wins.
- **Failure.** `bindCallback` treats an Error argument as data. `bindNodeCallback` removes the first argument and signals an error for anything except `null` or `undefined`, including `false` and `0`.
- **Synchronous throw.** When the operation reports success and then throws before returning, the activating observer receives the exception. In the tested case, a late observer stays open without a result or a new execution.

## When does a resource get released?

[using](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/using.ts#L32-L48) acquires a resource on connection and follows the selected source's timing. Once setup succeeds, completion, error and cancellation all trigger cleanup. Cancellation adds no terminal notification.

**The setup boundary matters in 7.8.2.** The release function is returned only after the selected source's subscription call returns. A throw in the source factory or conversion of a truthy invalid input can leave the acquired resource unreleased. Move fallible setup inside [defer](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/defer.ts#L52-L56) so the selected Observable reports the error during connection.

```ts
import { defer, using } from 'rxjs'

const steps: string[] = []
const readings$ = using(
  () => {
    steps.push('acquire')
    return { unsubscribe: () => steps.push('release') }
  },
  () => defer(() => {
    steps.push('setup')
    throw new Error('sensor unavailable')
  })
)

readings$.subscribe({ error: () => steps.push('error') })
// ['acquire', 'setup', 'error', 'release']
```

The [paired tests](../test/using.test.ts#L100-L134) record the missing release and the working alternative. A factory that fails during acquisition must handle its own partial allocations.

## Coverage and verification

The [machine inventory](../knowledge/rkus.json) now contains **120 canonical RKUs**. Ten of 33 planned source and static names have scoped tests. The pipeable track remains at 110 behaviors plus four aliases, with 113 of 114 names verified within scope. The [sequenceEqual discrepancy](OP-04.md) remains open.

All five adapters have local Production strategies in the [registry](../knowledge/dimensions.json). Of these five, only `fromEvent` has a Production implementation node in the [imported graph](../knowledge/upstream/graph.json). The [imported profiles](../knowledge/upstream/operator-profiles.json) omit `using`. These gaps limit graph and profile evidence.

All 42 focused cases passed locally against RxJS 7.8.2. The full project run passed 32 retrieval checks (`npm test`), source type checking (`npm run typecheck`) and 336 runtime cases (`npm run test:rxjs`). The four source test files also passed a separate strict TypeScript check. The retrieval checks reconcile the full 365-binding inventory, including 230 bindings with a reviewed RKU. They test lookup and provenance. The runtime suites exercise the behaviors below.

| Local tests | Passed | Observations |
| --- | ---: | --- |
| [Events](../test/events.test.ts) | 15 | Overlapping subscriptions, handler identity, options, argument shape, removal and failures |
| [Callbacks](../test/callbacks.test.ts) | 15 | Invocation sharing, replay, scheduling, cancellation, selectors and error timing |
| [Resources](../test/using.test.ts) | 12 | Acquisition, independent lifetimes, setup failures and teardown order |

All 61 upstream adapter cases passed locally. Across 116 referenced upstream spec files, the first run had one timing-sensitive failure in [window](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/operators/window-spec.ts#L285-L306). It passed in isolation and on the full rerun, which recorded **2,331 passing and three pending**. The pending cases are in [groupBy](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/operators/groupBy-spec.ts#L1391), [repeatWhen](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/operators/repeatWhen-spec.ts#L339) and [take](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/operators/take-spec.ts#L222). Passing characterizations preserve observed limitations, including the resource leak.

## Verified delivery

| Evidence | Result |
| --- | --- |
| [Machine snapshot](https://github.com/hansschenker/rxjs-rag/commit/7d3285217a4b6885c03c8449cc73b0ff7767653f) | Registry 0.26.0, JSON blob `fb725bf22db0b09bc50228926c98e2077f096876` |
| [Machine CI](https://github.com/hansschenker/rxjs-rag/actions/runs/51923285363) | 32 retrieval checks, 336 RxJS runtime tests and source type checking passed |
| [Teaching snapshot](https://github.com/hansschenker/rxjs-rku/commit/bb16c61731a6ac358e73684f10b76dbc17a4cbc4) | All 120 cards and the index matched regeneration from the [pinned JSON](https://github.com/hansschenker/rxjs-rku/blob/bb16c61731a6ac358e73684f10b76dbc17a4cbc4/data/source.json) |
| [Catalog build](https://github.com/hansschenker/rxjs-rku/actions/runs/51923355917/job/160535617017) | 13 tests passed, 123 pages built and the artifact was uploaded |
| [Pages deployment](https://github.com/hansschenker/rxjs-rku/actions/runs/51923355917/job/160535778496) | Configure Pages returned “Not Found”. GitHub skipped deployment. The teaching cards are available in the repository. |

[Previous session](SRC-01.md) · [Operator and source plan](operator-implementation-plan.md) · [Teaching catalog](https://github.com/hansschenker/rxjs-rku/blob/main/cards/README.md)

Hans Schenker and OpenAI ChatGPT (Astra)
