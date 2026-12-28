# SRC-07 — Compatibility and Source Constants

RxJS 7.8.2 · Registry 0.31.0 · 28 December 2026

## When is a source description established?

| Teaching card | Public binding | What flows | How it ends |
| --- | --- | --- | --- |
| [pairs](https://github.com/hansschenker/rxjs-rku/blob/main/cards/source-pairs.md) | `rxjs:pairs` (deprecated function) | Captured key-value tuples | Complete after the last tuple |
| [EMPTY](https://github.com/hansschenker/rxjs-rku/blob/main/cards/source-constant-empty.md) | `rxjs:EMPTY` (constant) | No values | Synchronous completion |
| [NEVER](https://github.com/hansschenker/rxjs-rku/blob/main/cards/source-constant-never.md) | `rxjs:NEVER` (constant) | No values | No natural termination |

## Snapshot now or read when connected?

[pairs](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/pairs.ts) evaluates `Object.entries(obj)` before returning an Observable. No subscription is required for those property reads. Each subscriber later walks the captured array; delivery is synchronous by default.

```ts
import { defer, from, pairs } from 'rxjs'

const labels = { a: 1, b: 2 }
const captured$ = pairs(labels)
const fresh$ = defer(() => from(Object.entries(labels)))

labels.a = 9

captured$.subscribe(console.log) // ['a', 1], ['b', 2]
fresh$.subscribe(console.log)    // ['a', 9], ['b', 2]
```

The capture is shallow. Replacing a scalar property later cannot change the stored tuple, but modifying a retained object payload can change what readers observe. Resubscriptions reuse the tuple objects; their delivery cursors are independent. This is not multicast or a deep immutable copy.

Only own enumerable string-keyed properties appear, with integer-index keys first in ascending order, then other string keys in property order. Symbols, inherited and non-enumerable properties are excluded. An Iterable overload does not cause iteration; a Map's entries do not appear unless exposed as enumerable own properties. Sparse-array holes are omitted and array keys are strings. A getter or proxy trap can throw synchronously during capture. Such a failure is not a notification from an Observable that has yet to be returned. `defer` can move capture into the subscription lifetime.

The deprecated second parameter is a scheduler. [from](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/from.ts) delegates to [scheduled](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/scheduled/scheduled.ts) and [scheduleArray](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/scheduled/scheduleArray.ts) when supplied. It changes delivery timing, not the earlier capture. A queue scheduler can still deliver synchronously; queued delivery can be cancelled independently for each connection. In 7.8.2 the recommended unscheduled replacement is `from(Object.entries(obj))`; for scheduled delivery use `scheduled(Object.entries(obj), scheduler)`.

## Can silence determine workflow progress?

Both [EMPTY](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/empty.ts) and [NEVER](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/never.ts) have type `Observable<never>`. Neither sends a next value. They are non-deprecated Observable constants, not functions. `empty() === EMPTY` and `never() === NEVER`, but the callable factory declarations are distinct, and `empty(scheduler)` can change timing. Reusing the same description introduces no shared execution.

| Consumer action | EMPTY | NEVER |
| --- | --- | --- |
| Subscribe | Complete before subscribe returns | Remain open silently |
| `concat(source, readings$)` | Connect to readings immediately | Never admit readings while active |
| `defaultIfEmpty('fallback')` | Emit fallback and complete | No fallback, because completion never arrives |
| External stop via `takeUntil(stop$)` | Already complete if no earlier stop | Complete the composed output on stop next and detach NEVER |
| Unsubscribe | No pending work | Close only that subscription, silently |

In the timed [local experiment](../test/compatibility-sources.test.ts), both workflows connect at frame 1. With EMPTY, the sensor starts at frame 1, sends x at 3 and completes at 5. With NEVER, cancelling at 7 releases the silent connection with no sensor subscription.

> The number of delivered values does not determine the lifetime of a reactive computation. A completion signal releases the next step; silence alone does not.

## Coverage and verification

The [registry](../knowledge/dimensions.json) now distinguishes callable sources (`binding.callForm: static`) from constants (`constant`). The two constant records retain the same production policies as the default legacy factories; they are separate binding scopes, not new exact aliases or different default notification traces. A policy-only query remains ambiguous until a binding form is specified. Exact qualified queries preserve case. Neither the [imported graph](../knowledge/upstream/graph.json) nor the [profile snapshot](../knowledge/upstream/operator-profiles.json) supplies exact implementation evidence for these three bindings.

| Track | Reviewed names | Canonical records | Exact aliases | Verified names within scope |
| --- | ---: | ---: | ---: | ---: |
| Pipeable operators | 114 / 114 | 110 | 4 | 113 |
| Sources and static APIs | 33 / 33 | 33 | 0 | 33 |
| Total | 147 / 147 | 143 | 4 | 146 |

The planned tracks now cover 253 of the 365 indexed qualified bindings. The other indexed names include declarations outside the two tracks, so this is not full API documentation. The source track contains 22 creation functions, two constants, seven N → 1 static combinators, one split helper and one explicit connection helper. The [sequenceEqual discrepancy](OP-04.md) remains excluded from the verified count. Historical transport and diagnostic qualifications remain in earlier reports.

| Evidence | Scope/result |
| --- | --- |
| [Local SRC-07 runtime suite](../test/compatibility-sources.test.ts) | 14 passed: capture and property ordering, shallow tuple identity, setup errors, optional scheduling, cancellation, constant identity, independent lifetimes, concat, fallback, control, iif and race |
| [pairs spec](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/observables/pairs-spec.ts) | 3 passing upstream cases: object entries, sync default, empty object |
| [empty spec](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/observables/empty-spec.ts) | 6 passing upstream cases: factory identity with EMPTY, synchronous completion and scheduled variant |
| [NEVER spec](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/observables/never-spec.ts) | 2 passing upstream cases: no notifications and constant identity |

All 50 retrieval tests, 554 native RxJS tests and source type checking passed locally on the released 7.8.2 package. The new suite separately passed strict TypeScript checking. Independent enumeration of the six 7.8.2 export entry points found 365 bindings with no missing, extraneous or mismapped public declarations. The previously identified tap spec blob mismatch is unrelated and remains open.

The three pinned upstream specs ran unchanged through TypeScript transpilation with Mocha against the released 7.8.2 package on Node 24.24.0 (11 passing). This is a scoped execution, not universal verification or a rerun of the entire upstream suite. The runtime cases verify JavaScript behavior, not the accuracy of every legacy TypeScript overload; pairs uses Object.entries even for its Iterable overload. Unbounded silence is established by implementation and finite observation plus cancellation tests rather than by waiting forever.

## Verified delivery

| Evidence | Result |
| --- | --- |
| [Machine commit](https://github.com/hansschenker/rxjs-rag/commit/bf6d8b79b4426c8812b7b7c7250ba5a23584b9b6) | Registry 0.31.0, canonical JSON blob `8c9e671dec7065775b82943f0ff43b32fe1e0674` |
| [Machine CI](https://github.com/hansschenker/rxjs-rag/actions/runs/52254376622/job/161592880030) | 50 retrieval checks, 554 runtime cases and TypeScript source check passed on Node 22 |
| [Teaching commit](https://github.com/hansschenker/rxjs-rku/commit/149891af96f6c829f9b2c8457f36e6ca660cf205) | All 143 cards and catalog index reproduced deterministically from the [pinned machine snapshot](https://github.com/hansschenker/rxjs-rku/blob/149891af96f6c829f9b2c8457f36e6ca660cf205/data/source.json). Committed Git blob hashes matched the generated files. |
| [Catalog CI](https://github.com/hansschenker/rxjs-rku/actions/runs/52254531173/job/161593383266) | 26 checks passed, 146 pages built, artifact uploaded |
| [Pages deployment](https://github.com/hansschenker/rxjs-rku/actions/runs/52254531173/job/161593771975) | Configure Pages returned Not Found. Deployment was skipped; GitHub repository cards remain available. |

[Previous session](SRC-06.md) · [Operator and source plan](operator-implementation-plan.md) · [Teaching catalog](https://github.com/hansschenker/rxjs-rku/blob/main/cards/README.md)

Hans Schenker and OpenAI ChatGPT (Astra)
