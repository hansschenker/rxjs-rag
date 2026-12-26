# SRC-03 — Time and Conditional Creation

RxJS 7.8.2 · Registry 0.27.0 · 26 December 2026

## What determines the next value?

A dashboard panel can show live readings or stored samples. When the panel opens, who starts the work? When it closes, what stops?

| Teaching card | Intention | What flows on one connection |
| --- | --- | --- |
| [interval](https://github.com/hansschenker/rxjs-rku/blob/main/cards/source-interval.md) | Count each period | Wait one period, then emit 0, 1, 2, … |
| [timer](https://github.com/hansschenker/rxjs-rku/blob/main/cards/source-timer.md) | Set the first deadline independently | Emit 0 and complete, or continue counting at a chosen period |
| [animationFrames](https://github.com/hansschenker/rxjs-rku/blob/main/cards/source-animationFrames.md) | Redraw before repaint | One `{ timestamp, elapsed }` per frame callback |
| [scheduled](https://github.com/hansschenker/rxjs-rku/blob/main/cards/source-scheduled.md) | Adapt existing input through a scheduler | Input values and termination, with work scheduled according to the input protocol |
| [iif](https://github.com/hansschenker/rxjs-rku/blob/main/cards/source-iif.md) | Choose a source when the panel opens | Only the selected input supplies notifications |

## A delay or a deadline?

Connect at virtual time 2. A six-unit delay ends at 8. A deadline at 6 leaves four units to wait. Both emit 0 and complete.

```ts
import assert from 'node:assert/strict'
import { timer } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'

const clock = new TestScheduler((actual, expected) => assert.deepEqual(actual, expected))
clock.run(({ expectObservable }) => {
  const deadline$ = timer(new Date(6), clock)
  expectObservable(deadline$, '--^').toBe('------(a|)', { a: 0 })
  expectObservable(timer(6, clock), '--^').toBe('--------(a|)', { a: 0 })
  expectObservable(deadline$, '---------^').toBe('---------(a|)', { a: 0 })
})
```

[Timer](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/timer.ts#L128-L186) subtracts `scheduler.now()` from a valid Date at each subscription. Both must use a compatible clock. An overdue deadline schedules with zero delay. Even a late periodic connection starts at 0 without catching up.

[Interval](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/interval.ts#L50-L57) delegates to a repeating timer. For positive periods, `interval(3)` first emits at 3 and `timer(0, 3)` first emits at 0 on a virtual clock. Each subscription owns its counter. Under the same clock, `timer(2, 3).pipe(take(2))` delivers 0 at 2, then 1 and completion at 5. The repeating source is cancelled at 5. Direct unsubscription is silent.

Both functions default to `asyncScheduler`. A negative interval period becomes zero. A negative timer repeat period selects a single emission. A zero repeat period keeps repeating and can run synchronously with `queueScheduler`. Bound such experiments with `take`.

## Which clock measures a frame?

[Animation frames](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/dom/animationFrames.ts#L75-L132) follow the host's frame callbacks. The default timestamp comes from the callback. Elapsed time uses `performance.now()` at delivery minus its reading at subscription. If the panel opens at 110, the host supplies timestamp 108 and the clock reads 113, the result is `{ timestamp: 108, elapsed: 3 }`. With a custom provider, each frame uses its current reading as the timestamp and subtracts its starting reading for elapsed time. A backwards clock can produce negative elapsed time. The host still controls frame arrivals.

Each connection starts its own loop. With `animationFrames().pipe(share())`, overlapping consumers use one loop and one start time. The last departure closes it. A consumer that closes during delivery prevents another request.

The [controlled host tests](../test/animation-frames.test.ts) expose 7.8.2 limits. Request ID zero bypasses the cancellation guard, although delivery and rearming stop. A clock throw at subscription reaches the observer. A later clock throw escapes the frame callback and leaves an open connection without a pending frame.

## What does scheduling control?

[scheduled](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/scheduled/scheduled.ts#L28-L50) checks for an interop Observable, array-like, Promise-like, async iterable, iterable and readable stream-like input in that order. The first match determines the behavior. An unsupported input throws at construction. A scheduled action need not imply a positive time delay.

| Input | What the scheduler controls | What closing can stop |
| --- | --- | --- |
| Observable or Promise | Attachment and notification delivery | Active Observable subscription and queued deliveries. An existing Promise can keep running. |
| Array-like | One item per action and a separate completion action | Future reads |
| Synchronous iterable | Iterator creation, then individual pulls | Future pulls, with `return()` called if available |
| Async iterable or reader fallback | Iterator creation and repeated pulls. Fulfillment delivers directly. | Future pulls. In-flight work and external cleanup need separate attention. |

In 7.8.2 the [async iterator adapter](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/scheduled/scheduleAsyncIterable.ts#L9-L30) can issue another pull while a result is pending. The test resolves the second request first and observes 2, then 1. Cancellation skips `iterator.return()`. The [reader fallback](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/scheduled/scheduleReadableStreamLike.ts) released its lock on exhaustion in the test, but early cancellation left it held. The adapter attaches no rejection handler to `next()` here. That last finding comes from source inspection.

## When is a branch chosen?

[iif](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/iif.ts#L83-L85) reads its condition once per subscription. Changing the flag affects the next connection. Current consumers keep their chosen branch. Pass both inputs explicitly, using `EMPTY` for a branch that should finish without a value.

```ts
import { defer, iif, of } from 'rxjs'

let live = false
const opened: string[] = []
const open = (name: string) => {
  opened.push(name)
  return of(name)
}
const readings$ = iif(() => live, defer(() => open('sensor')), defer(() => open('archive')))
// opened is still empty.
readings$.subscribe()
live = true
readings$.subscribe()
console.log(opened) // ['archive', 'sensor']
```

Passing `open('sensor')` and `open('archive')` directly would run both calls during construction. The [deferred factories](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/defer.ts#L52-L56) move that work inside the chosen subscription. A condition failure starts neither branch. A selected error propagates without switching. Closing disconnects the selected input. Sharing depends on that input.

## Coverage and verification

The [machine inventory](../knowledge/rkus.json) contains **125 canonical RKUs**. The source and static track covers **15 of 33** names. The pipeable track retains 110 behaviors and four aliases, with 113 of 114 names verified within scope. The [sequenceEqual discrepancy](OP-04.md) remains open.

All five strategies are local to the [registry](../knowledge/dimensions.json). Of these five, the [imported graph](../knowledge/upstream/graph.json) links only `interval` and `timer` to Production. The [profile snapshot](../knowledge/upstream/operator-profiles.json) omits `animationFrames` and `scheduled`.

| Local tests | Passed | Upstream RxJS 7.8.2 specs |
| --- | ---: | --- |
| [Delays, deadlines and independent counters](../test/time-sources.test.ts) | 14 | [interval](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/observables/interval-spec.ts), [timer](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/observables/timer-spec.ts) |
| [Frame clocks and cancellation](../test/animation-frames.test.ts) | 10 | [animationFrames](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/observables/dom/animationFrames-spec.ts) |
| [Scheduled protocols and teardown](../test/scheduled.test.ts) | 16 | [scheduled](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/scheduled/scheduled-spec.ts) |
| [Branch selection and subscription lifetimes](../test/iif.test.ts) | 10 | [iif](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/observables/if-spec.ts) |

All 50 project cases and all 38 upstream cases for these five APIs passed locally. The complete project run passed 35 retrieval checks (`npm test`), source type checking (`npm run typecheck`) and 386 runtime tests (`npm run test:rxjs`). The eight source test files also passed a separate strict TypeScript check. Retrieval checks distinguish the 235 reviewed bindings among all 365 exports. Runtime tests assess behavior within the stated scope. Virtual clocks and a simulated frame host check ordering and ownership. Browser repaint cadence and wall-clock precision remain outside this scope.

Across 121 referenced upstream files, the local run with `--expose-gc` recorded **2,369 passing and three pending**. The pending cases are in [groupBy](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/operators/groupBy-spec.ts#L1391), [repeatWhen](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/operators/repeatWhen-spec.ts#L339) and [take](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/operators/take-spec.ts#L222).

## Verified delivery

| Evidence | Result |
| --- | --- |
| [Machine snapshot](https://github.com/hansschenker/rxjs-rag/commit/26e0a4fbf3dc7d97d0cc8c09d8cd85080447a8a0) | Registry 0.27.0, JSON blob `377c9322449d1b07044bf881099151650774af42` |
| [Machine CI](https://github.com/hansschenker/rxjs-rag/actions/runs/51932154995) | 35 retrieval checks, 386 RxJS runtime tests and source type checking passed |
| [Teaching snapshot](https://github.com/hansschenker/rxjs-rku/commit/15f0bb734d5fcf9da888825534d2ae60bc26cd04) | All 125 cards and the index matched regeneration from the [pinned JSON](https://github.com/hansschenker/rxjs-rku/blob/15f0bb734d5fcf9da888825534d2ae60bc26cd04/data/source.json) |
| [Catalog build](https://github.com/hansschenker/rxjs-rku/actions/runs/51932246529/job/160563677466) | 15 tests passed, 128 pages built and the artifact was uploaded |
| [Pages deployment](https://github.com/hansschenker/rxjs-rku/actions/runs/51932246529/job/160563869194) | Configure Pages returned “Not Found”. GitHub skipped deployment. The cards are available in the repository. |

[Previous session](SRC-02.md) · [Operator and source plan](operator-implementation-plan.md) · [Teaching catalog](https://github.com/hansschenker/rxjs-rku/blob/main/cards/README.md)

Hans Schenker and OpenAI ChatGPT (Astra)
