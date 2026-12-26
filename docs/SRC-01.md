# SRC-01 — Basic source creation

RxJS 7.8.2 · Registry 0.25.0 · 26 December 2026

## What flows on each connection?

Start with the same two IDs. A cart view needs the whole selection. A delivery workflow needs one ID at a time. The input can stay the same while the choice of source changes what counts as one message.

| Teaching card | Production policy | Example | Delivery on a full connection |
| --- | --- | --- | --- |
| [of](https://github.com/hansschenker/rxjs-rku/blob/main/cards/source-of.md) | `emit-arguments` | `of([12, 13])` | One array by reference, then complete |
| [from](https://github.com/hansschenker/rxjs-rku/blob/main/cards/source-from.md) | `adapt-input` | `from([12, 13])` | 12, 13, then complete |
| [defer](https://github.com/hansschenker/rxjs-rku/blob/main/cards/source-defer.md) | `call-factory` | `defer(() => of(currentId))` | The ID read at connection, then complete |
| [generate](https://github.com/hansschenker/rxjs-rku/blob/main/cards/source-generate.md) | `iterate-state` | Start at 1, double while below 8 | 1, 2, 4, then complete |
| [range](https://github.com/hansschenker/rxjs-rku/blob/main/cards/source-range.md) | `count-up` | `range(12, 2)` | 12, 13, then complete |

All five establish a sequence at a **0 → 1** boundary. The zero counts incoming pipeline ports. Arguments, including an existing input or factory, are configuration. The [source tests](../test/sources.test.ts) separate production from activation and measure both delivery and resource lifetime.

- **Time and cancellation.** Ordinary arrays and integer ranges run synchronously. A supplied Promise may already be running. Closing stops its delivery without aborting that work. A nonpositive range completes synchronously even with the legacy scheduler overload. The scheduler controls positive scheduled ranges.
- **State and sharing.** A single iterator can be exhausted across connections. `defer` can supply a fresh one, or return the same shared source every time. `generate` checks before projecting and advances only on demand for another step. An initial object is reused by reference.
- **Failure.** Invalid `from(undefined)` throws at construction in JavaScript. With `defer(() => undefined)` the factory result fails during connection and the consumer receives a TypeError. Compare [defer](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/defer.ts) with [innerFrom](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/innerFrom.ts). Both calls lie outside the TypeScript contract.

## Topology evidence

The [registry](../knowledge/dimensions.json) defines five provisional local SRC strategies. The imported graph links `of`, `from` and `defer` to Production. It has no implementation nodes for `generate` and `range`. For those two, the implementation ID is null and the graph expansion is empty. Their public API, pinned code, tests and local production policy remain available. No inferred edges were added to the imported graph.

The [machine records](../knowledge/rkus.json) keep seven perspectives, including explicit decision rules, examples and links to pinned implementation and spec files. Exact lookup uses the root entry point. The [retrieval tests](../test/retrieval.test.mjs) check all 365 qualified exports and verify that a broad intention still reports ambiguity when the result limit is one.

## Who owns the connection?

Start with one cold source that records each activation and teardown. Compose two outputs separately and let their consumers overlap. Then close the first consumer and finally the second.

| Setup | Starts | Stops after first close | Stops after last close |
| --- | ---: | ---: | ---: |
| One legacy connectable, two `refCount()` outputs | 1 | 0 | 1 |
| Two `share()` outputs over the cold source | 2 | 1 | 2 |

The [7.8.2 implementation](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/refCount.ts#L65-L117) keeps the reference count on the connectable. Each observer remembers the connection it joined. Retrieval now distinguishes `per-existing-connectable` from `per-composed-shared-instance`. The existing synchronous initial activation caveat still applies.

## Synchronous boundaries

The [runtime tests](../test/reactive.test.ts) characterize these exact orderings. Each row describes RxJS 7.8.2 behavior in the stated case.

| Binding | Trigger | Observed trace |
| --- | --- | --- |
| [switchMap](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/switchMap.ts#L102-L124) | Projecting A sends B to the same source before returning. | B connects before A. Both can deliver. After outer completion, B completing can close A. |
| [take](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/take.ts#L59-L66) | The consumer calls source.error while receiving the first value under `take(1)`. | A, error, teardown. No completion follows. |
| [throttle](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/throttle.ts#L92-L138) | Trailing only, A and B, alternating immediate and silent open durations. | Selector calls A, A, B, B. Both values arrive. Two silent controls overlap, then both close. |
| [sample](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/sample.ts#L51-L69) | The data source finishes synchronously. | Completion precedes notifier setup with a closed subscriber and immediate teardown. No value is sampled. |
| [sequenceEqual](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/sequenceEqual.ts#L104-L123) | The first input fails synchronously. | Error, comparison setup with a closed subscriber, teardown. No Boolean. The [unequal-length discrepancy](OP-04.md) remains separately characterized. |

## Verified delivery

| Evidence | Result |
| --- | --- |
| [Canonical machine snapshot](https://github.com/hansschenker/rxjs-rag/commit/9f1cb059f213b4324b00b38931023d1af9b4321a) | Registry 0.25.0, JSON blob `dcb30bc66573fb28e5748e9a6e97c95ac3f25878` |
| [Machine CI](https://github.com/hansschenker/rxjs-rag/actions/runs/51919861849) | 29 retrieval tests, 294 runtime tests and source type checking passed |
| [Teaching snapshot](https://github.com/hansschenker/rxjs-rku/commit/8e7c1a6902c0a05a35a3603976bbab261c31a533) | All 115 cards and the index matched the renderer using the pinned JSON |
| [Catalog CI](https://github.com/hansschenker/rxjs-rku/actions/runs/51919935336/job/160524552704) | 10 tests and 118 pages built successfully. The artifact was uploaded. |
| [Pages deployment](https://github.com/hansschenker/rxjs-rku/actions/runs/51919935336/job/160524699222) | Configure Pages returned HTTP 404 and deployment was skipped. The cards are available in GitHub. |

## Verification

Run `npm test`, `npm run typecheck` and `npm run test:rxjs` in this repository. The local Node 24 run passed 29 retrieval checks and 294 runtime tests, including 16 source cases. TypeScript checked the source contracts specified in [tsconfig](../tsconfig.json). Runtime tests use type stripping.

A separate local run transpiled the 111 referenced upstream spec files from tag 7.8.2 and executed them against npm RxJS 7.8.2 with Mocha. All 90 new source cases passed. Across both tracks, 2,270 cases passed and three upstream cases were skipped in [groupBy](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/operators/groupBy-spec.ts#L1391), [repeatWhen](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/operators/repeatWhen-spec.ts#L339) and [take](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/operators/take-spec.ts#L222). The project checks the delivery-time error case for take independently.

Scoped verification covers 113 of 114 reviewed pipeable names and 5 of 33 planned source and static names. Characterization preserves known counterexamples. Rendering checks consistency with the pinned snapshot. Neither guarantees correctness for every possible producer, scheduler or feedback order.

[Operator and source plan](operator-implementation-plan.md) · [Teaching catalog](https://github.com/hansschenker/rxjs-rku/blob/main/cards/README.md) · [Essential Statement 182](https://github.com/hansschenker/rxjs-cse-glossary/blob/main/ESSENTIAL-STATEMENTS.md#four-questions-about-operator-behavior)

Hans Schenker and OpenAI ChatGPT (Astra)
