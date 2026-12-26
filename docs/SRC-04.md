# SRC-04 — Static Coordination

RxJS 7.8.2 · Registry 0.28.0 · 26 December 2026

## Two inputs, five results

Two sensors report readings. A dashboard needs the latest pair, a report needs the final pair and a calibration check needs corresponding pairs. A log simply records readings. Should its two readers run together or one after the other?

In the [shared experiment](../test/static-coordination.test.ts), each cold input starts its own clock on subscription. A emits A1 at frame 1 and A2 at 4, then completes at 8. B emits B1 at 2 and B2 at 6, then completes at 10. Connect the result at frame 0.

| Teaching card | What triggers delivery? | Values at output frames | Completion |
| --- | --- | --- | ---: |
| [combineLatest](https://github.com/hansschenker/rxjs-rku/blob/main/cards/source-combineLatest.md) | Any update once all inputs have supplied a value | 2 → [A1, B1] · 4 → [A2, B1] · 6 → [A2, B2] | 10 |
| [forkJoin](https://github.com/hansschenker/rxjs-rku/blob/main/cards/source-forkJoin.md) | All inputs have finished with a value | 10 → [A2, B2] | 10 |
| [zip](https://github.com/hansschenker/rxjs-rku/blob/main/cards/source-zip.md) | Each queue holds an unpaired value | 2 → [A1, B1] · 6 → [A2, B2] | 8 |
| [merge](https://github.com/hansschenker/rxjs-rku/blob/main/cards/source-merge.md) | Any active input sends a value | 1 → A1 · 2 → B1 · 4 → A2 · 6 → B2 | 10 |
| [concat](https://github.com/hansschenker/rxjs-rku/blob/main/cards/source-concat.md) | The current input sends a value | 1 → A1 · 4 → A2 · 10 → B1 · 14 → B2 | 18 |

Why does `zip` finish at 8? A's queue is already empty when A completes. No further pair is possible, so B is disconnected. Why does `concat` finish at 18? B first connects at 8. With a live, non-replaying B, earlier readings would be missed.

## What does completion tell us?

- [combineLatest](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/combineLatest.ts#L197-L292) retains one latest value per input. A completed input's value remains available. If an input finishes empty, no tuple is possible, yet 7.8.2 still waits for all inputs to finish normally.
- [forkJoin](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/forkJoin.ts#L145-L184) retains the last value from each input. Empty completion ends the result immediately without a value. An actual `undefined` emission counts as a value.
- [zip](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/zip.ts#L53-L116) consumes one oldest value per input for each tuple. A completed input can still contribute buffered values. A faster input can accumulate an unbounded queue while waiting for a slower peer.

Try `EMPTY` followed by `NEVER` as the two inputs. `forkJoin` and `zip` send only completion. `combineLatest`, `merge` and `concat` stay open without emitting. Reversing the order keeps `concat` on `NEVER` forever, so it never connects to `EMPTY`.

## When can the next input connect?

[merge](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/merge.ts#L88-L100) admits all inputs by default. With `merge(a$, b$, c$, 2)`, C waits until either A or B finishes. [concat](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/concat.ts#L113-L115) admits one at a time. Both forward each occurrence and complete after all work drains. Overlap is possible even though subscriptions begin in argument order. A synchronous A can finish before B starts.

Use a positive integer for bounded concurrency. With multiple inputs, [the admission check](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeInternals.ts#L44-L54) compares the active count directly with the limit. A limit of 1.5 admits two inputs. Zero, negative or NaN admits none and leaves the result open. A single input bypasses that limit.

By default the inputs determine delivery time. The scheduler overloads on `merge` and `concat` schedule enumeration of the input list. With zero or one input, `merge` bypasses scheduling. In 7.8.2 the scheduler overloads on [merge](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/merge.ts#L9-L18) and [combineLatest](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/combineLatest.ts#L28-L62) carry the `@deprecated` tag. The [concat signature](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/concat.ts#L7-L10) accepts a scheduler without that tag.

The `combineLatest` scheduler also affects input conversion. With two synchronous arrays `[1, 2]` and `[3, 4]`, the default first pair is [2, 3]. Scheduling individual reads on a virtual clock produces [1, 3] first.

## Which argument shape is intended?

Import the static functions from `rxjs`. With `const inputs = [a$, b$]`, pass `inputs` directly to `combineLatest`, `forkJoin` or `zip`. For `merge(...inputs)` and `concat(...inputs)`, spread the list. Supplying the array as one argument makes the two Observable objects themselves the emitted values.

`combineLatest` and `forkJoin` also accept a plain object and preserve its keys. Their positional source overloads are deprecated. All three tuple functions support a result selector receiving positional values. A selector throw errors the result. The [zip tests](../test/static-zip.test.ts) also show how synchronous feedback inside a selector can deliver the second pair before the first, or suppress the first when the nested delivery completes the result.

An empty source list completes without a value. The 7.8.2 type declarations also accept `forkJoin(null)` and `forkJoin(undefined)`. Both calls produce a TypeError on subscription.

## Ownership and failure

Each connection has its own coordination state. Sharing depends on the inputs or an explicit sharing policy. Direct cancellation disconnects active inputs without sending completion. An input error ends the result and disconnects peers. Queued work in `merge` and `concat` stays unstarted.

An early synchronous terminal notification can precede setup of a later input. In the [7.8.2 tests](../test/latest-join.test.ts), both `combineLatest` and `forkJoin` enter a later producer with an already closed subscriber after a synchronous input error. Teardown follows immediately. The same happens for `forkJoin` after an empty input. The tested `zip`, `merge` and `concat` paths skip later setup after a synchronous error.

## Coverage and verification

The [machine inventory](../knowledge/rkus.json) contains **130 canonical RKUs**. The source and static track covers **20 of 33** names, including these five static combinators. The pipeable track retains 110 behaviors and four aliases, with 113 of 114 names verified within scope. The [sequenceEqual discrepancy](OP-04.md) remains open.

The [imported graph](../knowledge/upstream/graph.json) identifies only `forkJoin` among these five as a static implementation. The other four same-named nodes belong to `rxjs/operators`. The [profiles](../knowledge/upstream/operator-profiles.json) match by name alone. Use qualified bindings such as `rxjs:merge` and `rxjs/operators:merge` to distinguish the two declarations. For example, `zip([a$, b$])` pairs the emitted values. In `a$.pipe(pipeableZip([b$]))`, the array supplies the Observable object `b$` itself as the second tuple member.

| Project tests | Passed | Pinned RxJS 7.8.2 specs |
| --- | ---: | --- |
| [Five-way comparison, bindings and lifetimes](../test/static-coordination.test.ts) | 5 | Shared traces across the five functions |
| [Readiness and final values](../test/latest-join.test.ts) | 21 | [combineLatest](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/observables/combineLatest-spec.ts) · [forkJoin](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/observables/forkJoin-spec.ts) |
| [Positional pairing](../test/static-zip.test.ts) | 14 | [zip](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/observables/zip-spec.ts) |
| [Overlapping and sequential connections](../test/static-flatten.test.ts) | 21 | [merge](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/observables/merge-spec.ts) · [concat](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/observables/concat-spec.ts) |

The full project run passed 39 retrieval checks (`npm test`), source type checking (`npm run typecheck`) and 447 runtime tests (`npm run test:rxjs`). The four new test files also passed a separate strict TypeScript check. The 61 new cases include the cold comparison above and the [live sensor example](https://github.com/hansschenker/rxjs-rku/blob/main/README.md#src-04--static-coordination). The reentrant and invalid argument tests characterize 7.8.2 behavior outside the ordinary construction scope.

All 177 upstream cases for the five static functions passed locally. Across 126 referenced upstream files, the run with `--expose-gc` recorded **2,546 passing and three pending**. The pending cases are in [groupBy](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/operators/groupBy-spec.ts#L1391), [repeatWhen](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/operators/repeatWhen-spec.ts#L339) and [take](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/operators/take-spec.ts#L222).

## Verified delivery

| Evidence | Result |
| --- | --- |
| [Machine snapshot](https://github.com/hansschenker/rxjs-rag/commit/4ef0f08a53e87cd101058b2a17bc86cd276a2c61) | Registry 0.28.0, JSON blob `46a4c543f406ff031a6be8524e97b62dc5aae381` |
| [Machine CI](https://github.com/hansschenker/rxjs-rag/actions/runs/51935482202) | 39 retrieval checks, 447 RxJS runtime tests and source type checking passed |
| [Teaching snapshot](https://github.com/hansschenker/rxjs-rku/commit/d006e28d09589f9659de8fc85db65569bb7e1795) | All 130 cards and the index matched regeneration from the [pinned JSON](https://github.com/hansschenker/rxjs-rku/blob/d006e28d09589f9659de8fc85db65569bb7e1795/data/source.json) |
| [Catalog build](https://github.com/hansschenker/rxjs-rku/actions/runs/51935573791/job/160574210969) | 18 tests passed, 133 pages built and the artifact was uploaded |
| [Pages deployment](https://github.com/hansschenker/rxjs-rku/actions/runs/51935573791/job/160574389057) | Configure Pages returned “Not Found”. GitHub skipped deployment. The cards are available in the repository. |

[Previous session](SRC-03.md) · [Operator and source plan](operator-implementation-plan.md) · [Teaching catalog](https://github.com/hansschenker/rxjs-rku/blob/main/cards/README.md)

Hans Schenker and OpenAI ChatGPT (Astra)
