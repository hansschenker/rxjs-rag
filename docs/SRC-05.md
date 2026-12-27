# SRC-05 — Static Routing, Connection and Error

RxJS 7.8.2 · Registry 0.29.0 · 27 December 2026

## Which input runs, and who can stop it?

Two displays need even and odd readings from the same sensor. If both displays subscribe, how many times does the sensor start? The answer depends on how we connect the two branches. These five functions from `rxjs` let us choose a source, route values, control a shared execution or decide what happens after failure.

| Teaching card | What happens in the experiment? |
| --- | --- |
| [race](https://github.com/hansschenker/rxjs-rku/blob/main/cards/source-race.md) | B sends x at frame 2. A and C disconnect at 2. B sends y at 5 and errors at 7. |
| [partition](https://github.com/hansschenker/rxjs-rku/blob/main/cards/source-partition.md) | With a repeatable on-demand source, connecting the even and odd views separately starts the source twice. |
| [connectable](https://github.com/hansschenker/rxjs-rku/blob/main/cards/source-connectable.md) | Attach both views before calling `connect()`. One execution sends 1, 2, 3, 4. The views receive 2, 4 and 1, 3 respectively. |
| [onErrorResumeNext](https://github.com/hansschenker/rxjs-rku/blob/main/cards/source-onErrorResumeNext.md) | A completes at frame 3. B errors at 6. C errors at 9. The consumer receives a at 1, b at 4, c at 8 and completion at 9. |
| [throwError](https://github.com/hansschenker/rxjs-rku/blob/main/cards/source-throwError.md) | Two subscriptions call the factory twice. Each receives one error, zero values and no completion. |

## When does a race end?

[race](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/race.ts) connects contenders in order. The first value selects the winner and disconnects active peers before delivery. The winner can keep sending values. A completion or error before any value ends the entire race. A synchronous decision can prevent later inputs from starting. With no contenders the result stays open until cancelled.

## Can a reading reach both displays?

[partition](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/partition.ts) builds two filtered views. Each subscription evaluates the predicate independently and starts its index at zero. In the [live sequence test](../test/static-routing.test.ts), the even-index view joins at frame 0 and the odd-index view at 2. The source sends a at 1, b at 3 and c at 5. Both views reject b because its indices are 1 and 0. Both accept c because its indices are 2 and 1. Closing either view leaves the other connected.

[connectable](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/connectable.ts) creates a Subject immediately by default. Consumers attach to that Subject. The owner starts the source with `connect()` and can stop it using the returned subscription. In the [timed experiment](../test/connectable.test.ts) the source stays connected from frame 2 through 13, even with no consumers between 8 and 10. The reading at 9 is lost to the next arrival.

By default, manual disconnection replaces the Subject. Earlier consumers stay open on the old Subject and need their own teardown. Completion or error reaches attached consumers before reset. With `resetOnDisconnect: false` the same Subject survives a gap and retains a terminal state. Reconnecting a terminated Subject can start work whose values nobody receives. Calling `connect()` again during synchronous startup can also start a second execution before the first call returns.

## What happens after an error?

[onErrorResumeNext](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/onErrorResumeNext.ts) connects one input at a time. Either completion or error advances the list. A live input can lose values before its turn. An input that stays open holds up the rest. Invalid input conversions are skipped. Exhausting the list completes the result, even after the final input fails.

**Cancellation can still run setup.** In 7.8.2 the next subscription is registered as a finalizer. The [cancellation experiment](../test/static-errors.test.ts) closes the active input at frame 5. Both remaining inputs open and close at frame 5, without delivering anything. Even after `take(1)`, a later factory can run with its subscriber already closed.

[throwError](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/throwError.ts) normally calls the error factory synchronously at subscription. Returning an error delivers it through the error channel. The deprecated direct-value overload reuses the supplied object. With the deprecated scheduler argument the factory itself runs in a zero-delay action. Cancelling before that action runs prevents creation. With `observeOn` only delivery is delayed. A factory that throws inside a deferred action can escape through the scheduler, as the virtual-clock test demonstrates.

## Coverage and verification

The [machine inventory](../knowledge/rkus.json) contains **135 canonical RKUs**. The source and static track has **25 of 33 names** reviewed and verified within scope. The pipeable track covers 110 behaviors plus four aliases, with 113 of 114 names verified within scope. The [sequenceEqual discrepancy](OP-04.md) remains open.

Use qualified bindings or filter by `binding.callForm` with `static` or `pipeable` in [retrieval](LLM.md#routing-activation-and-errors). A single result limit preserves the ambiguity of all three shared names. The [imported graph](../knowledge/upstream/graph.json) nodes for `race`, `partition` and `onErrorResumeNext` describe the pipeable forms. In particular, `rxjs/operators:onErrorResumeNext` aliases `onErrorResumeNextWith`. The root `rxjs:onErrorResumeNext` takes the entire list. The graph identifies `connectable` as a static helper with strategy `SHR.Connection` and execution topology Distribution. It has no `throwError` node. Only `race`, `partition` and `throwError` have [name-only profiles](../knowledge/upstream/operator-profiles.json) in this batch.

| Project tests | Passed | Pinned RxJS 7.8.2 specs |
| --- | ---: | --- |
| [Selection and independent views](../test/static-routing.test.ts) | 18 | [race](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/observables/race-spec.ts) · [partition](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/observables/partition-spec.ts) |
| [Shared execution and connection lifetime](../test/connectable.test.ts) | 12 | [connectable](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/observables/connectable-spec.ts) |
| [Error creation, continuation and cancellation](../test/static-errors.test.ts) | 13 | [onErrorResumeNext](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/observables/onErrorResumeNext-spec.ts) · [throwError](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/observables/throwError-spec.ts) |

The 43 new local cases include characterization of invalid inputs, reentrant connection, setup during cancellation and a throwing scheduled factory. These observations are specific to 7.8.2.

The local project run passed **43 retrieval checks** (`npm test`), **490 behavioral tests** (`npm run test:rxjs`) and source type checking (`npm run typecheck`). The three new test files also passed a separate strict TypeScript check. The [binding comparison](../test/static-routing.test.ts) exercises both import paths and checks the exact continuation alias. The inventory check compares the schedule and canonical mappings with all 365 qualified bindings in the pinned API index. It finds 245 reviewed bindings.

All **46 cases** from the five upstream specs linked above passed locally. The wider run used the 131 distinct referenced spec files from the 7.8.2 tag, transpiled for Mocha and run against the published 7.8.2 package with `--expose-gc`. It recorded **2,592 passing, three pending and zero failures**. The pending tests belong to [groupBy](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/operators/groupBy-spec.ts#L1391), [repeatWhen](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/operators/repeatWhen-spec.ts#L339) and [take](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/operators/take-spec.ts#L222). This run covers the referenced upstream specs only.

## Verified delivery

| Evidence | Result |
| --- | --- |
| [Machine snapshot](https://github.com/hansschenker/rxjs-rag/commit/6c16dc836a2c3d349c9fad95ce66b8b3c129627e) | Registry 0.29.0, JSON blob `28e7f100de067b275aa674032d34b66310eff58c` |
| [Machine CI](https://github.com/hansschenker/rxjs-rag/actions/runs/52060153898) | 43 retrieval checks, 490 RxJS cases and source type checking passed |
| [Teaching snapshot](https://github.com/hansschenker/rxjs-rku/commit/502fdd4b456e87e3ad98c2c57e672358d9ccf218) | All 135 cards and the index matched regeneration from the [pinned machine data](https://github.com/hansschenker/rxjs-rku/blob/502fdd4b456e87e3ad98c2c57e672358d9ccf218/data/source.json) |
| [Catalog build](https://github.com/hansschenker/rxjs-rku/actions/runs/52060222628/job/160971291310) | 21 tests passed, 138 pages built and the artifact was uploaded |
| [Pages deployment](https://github.com/hansschenker/rxjs-rku/actions/runs/52060222628/job/160971437054) | Configure Pages returned “Not Found”. GitHub skipped deployment. The cards are available in the repository. |

[Try the two displays with one sensor](https://github.com/hansschenker/rxjs-rku/blob/502fdd4b456e87e3ad98c2c57e672358d9ccf218/README.md#src-05--static-routing-connection-and-error). For the related question of which readings belong together, see [Essential Statement 215 on static coordination](https://github.com/hansschenker/rxjs-cse-glossary/blob/3ffd34a9264b914296b993256a00bbcc716cc958/ESSENTIAL-STATEMENTS.md#static-coordination).

[Previous session](SRC-04.md) · [Operator and source plan](operator-implementation-plan.md) · [Teaching catalog](https://github.com/hansschenker/rxjs-rku/blob/main/cards/README.md)

Hans Schenker and OpenAI ChatGPT (Astra)
