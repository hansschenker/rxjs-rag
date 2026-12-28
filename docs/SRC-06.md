# SRC-06 — External Sources and Legacy Empty/Never Functions

RxJS 7.8.2 · Registry 0.30.0 · 28 December 2026

## What does a second display start?

Two displays need a sensor reading. Should each request a fresh snapshot, or should they follow the same live feed? If a sensor is disabled, should the workflow move on to the next sensor or wait indefinitely?

| Teaching card | Public binding | What the display receives by default |
| --- | --- | --- |
| [ajax](https://github.com/hansschenker/rxjs-rku/blob/main/cards/source-ajax.md) | `rxjs/ajax:ajax` | One response after a successful download, then completion |
| [fromFetch](https://github.com/hansschenker/rxjs-rku/blob/main/cards/source-fromFetch.md) | `rxjs/fetch:fromFetch` | One Response as soon as headers are available, then completion |
| [webSocket](https://github.com/hansschenker/rxjs-rku/blob/main/cards/source-webSocket.md) | `rxjs/webSocket:webSocket` | Live incoming messages from the shared socket while attached |
| [empty](https://github.com/hansschenker/rxjs-rku/blob/main/cards/source-empty.md) | `rxjs:empty` | Immediate completion without a reading |
| [never](https://github.com/hansschenker/rxjs-rku/blob/main/cards/source-never.md) | `rxjs:never` | No reading, error or completion |

## Does HTTP 503 end the workflow with an error?

Each subscription to [ajax](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/ajax/ajax.ts#L294-L309) or [fromFetch](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/dom/fetch.ts#L95-L142) starts an independent request. A server replies with status 503. The two displays can see different outcomes even with the same reply.

- [ajax checks the status on load](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/ajax/ajax.ts#L478-L501). Status 503 produces an `AjaxError`. For a status below 400, a successful response conversion produces an `AjaxResponse` and completion. Optional upload and download progress can produce earlier values, even before a later failure.
- [fromFetch passes on a fulfilled Response](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/dom/fetch.ts#L141-L180) even for 503. The consumer can inspect `response.ok` and decide what to do. A rejected fetch reaches the error channel.

**What exactly gets cancelled?** In the [XHR experiment](../test/ajax.test.ts), the display connects at frame 2 and leaves at 6. The request is aborted at 6. The display receives no terminal notification. An external abort event while still subscribed produces an error. With progress enabled, even `take(1)` can end the request before the final reading.

The [fetch experiment](../test/from-fetch.test.ts) uses a response whose body arrives after the headers. By default the request stops being abortable through this subscription before the Response is delivered. Reading the body later in `switchMap` leaves that request outside its control. With `fromFetch(url, { selector: response => response.text() })`, leaving while the body is pending aborts the request signal. More generally, the selector can supply a sequence of zero or more values. Its completion ends the result.

## Who owns the live feed?

[webSocket](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/dom/webSocket.ts#L159-L161) returns a subject. The [first subscription](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/dom/WebSocketSubject.ts#L368-L386) starts the socket. Overlapping subscribers to that instance share it. Two calls with the same URL create separate subjects.

In the [timed experiment](../test/web-socket.test.ts), the socket opens at frame 1. Readings a, b and c arrive at frames 2, 4 and 6. The first display subscribes at 0 and leaves at 5, receiving a and b. The second joins at 3 and leaves at 7, receiving b and c. It gets no replay of a. Its departure closes the last connection. A later subscriber starts a new session.

**Sending and receiving have different rules.** Calling `next` queues an outbound value until the socket opens. It neither starts a connection nor supplies a local reading. The [7.8.2 defaults](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/dom/WebSocketSubject.ts#L146-L150) use `JSON.stringify` for outgoing values and `JSON.parse` for incoming messages. Use `deserializer` to change decoding. The deprecated `resultSelector` is ignored in this implementation.

On an open socket, [complete() and error({ code, reason })](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/dom/WebSocketSubject.ts#L310-L364) request closure. If a close event follows, its `wasClean` flag determines the incoming terminal signal. A clean close can complete both displays even after a coded error request. An unclean close reports an error even after a request to complete.

## Can silence move a workflow forward?

Compare `concat(empty(), readings$)` with `concat(never(), readings$)`. Neither first input sends a value. [empty()](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/empty.ts#L66-L79) completes synchronously, so the next source connects immediately. [never()](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/never.ts#L37-L44) keeps its subscription open and the next source never connects. In the [timed comparison](../test/silent-sources.test.ts), both workflows start at frame 1. The first receives x at 3 and completes at 5. The second is cancelled silently at 7, with zero subscriptions to the sensor.

Both functions are deprecated in 7.8.2. Their no-argument calls return the constants `EMPTY` and `NEVER` respectively. With `empty(scheduler)`, the scheduler decides when completion runs. Closing before a deferred action executes cancels it. The suggested scheduled form is `scheduled([], scheduler)`.

## Coverage and verification

The [machine inventory](../knowledge/rkus.json) contains **140 canonical RKUs** and covers **250 of 365 qualified bindings**. The [source and static track](operator-implementation-plan.md#separate-source-and-static-combinator-track) has **30 of 33 names** reviewed and verified within scope. The pipeable track covers 110 behaviors plus four exact aliases, with 113 of 114 names verified within scope. The [sequenceEqual discrepancy](OP-04.md) remains open.

The [imported graph](../knowledge/upstream/graph.json) has no implementation nodes for these five functions. Only `ajax` and `empty` have [name-only profiles](../knowledge/upstream/operator-profiles.json). The local tests drive controlled XHR events, fetch responses and socket events without a network. They verify RxJS decisions and transport calls. Browser-specific networking and remote server behavior remain outside this scope.

| Project tests | Passed | Pinned RxJS 7.8.2 specs |
| --- | ---: | --- |
| [XHR status, progress and abort](../test/ajax.test.ts) | 12 | [ajax](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/observables/dom/ajax-spec.ts) |
| [Response and body lifetimes](../test/from-fetch.test.ts) | 13 | [fromFetch](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/observables/dom/fetch-spec.ts) |
| [Two-way messages and socket lifetime](../test/web-socket.test.ts) | 15 | [webSocket](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/observables/dom/webSocket-spec.ts) |
| [Completion and silence](../test/silent-sources.test.ts) | 10 | [empty](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/observables/empty-spec.ts) · [NEVER](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/observables/never-spec.ts) |

The upstream `never-spec.ts` exercises only the `NEVER` constant. The local suite checks the legacy function directly.

The local project passed **47 retrieval checks**, **540 RxJS runtime tests** including 50 SRC-06 cases, and source type checking. The four new suites also passed a separate strict TypeScript check. The inventory test checks every public binding in the pinned index. `ajax` is a callable constant [exported from rxjs/ajax](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/ajax/index.ts) and counted here as one public function. Its convenience methods are outside the scope of this record.

### How does the host affect upstream verification?

The five referenced spec files were run unchanged through TypeScript transpilation and Mocha against the released 7.8.2 package. The full run used the 136 distinct referenced spec files with garbage collection exposed.

| Node runtime | Five SRC-06 specs | All referenced specs |
| --- | --- | --- |
| 18.20.8 | 105 passed | 2,697 passed, 3 pending |
| 24.24.0 | 103 passed, 2 failed | 2,695 passed, 3 pending, 2 failed |

The two Node 24 failures also reproduce when running only the new specs.

- The [old XHR JSON fallback assertion](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/observables/dom/ajax-spec.ts#L351-L362) expects a particular parser message. Node 24 produces a different message for the same SyntaxError. The local test checks the error type and absence of a delivered response.
- The [constructor availability assertion](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/observables/dom/webSocket-spec.ts#L754-L762) expects construction to fail without an injected constructor. Node 24 supplies a global one. The local test installs a controlled constructor, removes its availability and checks both outcomes without opening a network connection.

The pending cases are in [groupBy](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/operators/groupBy-spec.ts#L1391), [repeatWhen](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/operators/repeatWhen-spec.ts#L339) and [take](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/operators/take-spec.ts#L222). Two earlier Node 24 attempts were interrupted by a timing-sensitive [buffer test](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/operators/buffer-spec.ts) using a 3 ms interval and an 8 ms timeout. The table gives the completed runs. The three export checks in [ajax](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/ajax/index-spec.ts) and [webSocket](https://github.com/ReactiveX/rxjs/blob/7.8.2/spec/websocket/index-spec.ts) passed separately on Node 24.

## Verified delivery

| Evidence | Result |
| --- | --- |
| [Machine snapshot](https://github.com/hansschenker/rxjs-rag/commit/f1234b425ad63ad1e0b833098c95c63e11f19cda) | Registry 0.30.0, JSON blob `e70cf674bfa6cdf3b147f7a2aa483d42d023a982` |
| [Machine CI](https://github.com/hansschenker/rxjs-rag/actions/runs/52237627269) | 47 retrieval checks, 540 RxJS cases and source type checking passed |
| [Teaching snapshot](https://github.com/hansschenker/rxjs-rku/commit/1b6fd12ce6780539c2c52ae86bdf3be01c27c22f) | All 140 cards and the index matched regeneration from the [pinned machine data](https://github.com/hansschenker/rxjs-rku/blob/1b6fd12ce6780539c2c52ae86bdf3be01c27c22f/data/source.json) |
| [Catalog build](https://github.com/hansschenker/rxjs-rku/actions/runs/52237740232/job/161539876934) | 24 checks passed, 143 pages built and the artifact was uploaded |
| [Pages deployment](https://github.com/hansschenker/rxjs-rku/actions/runs/52237740232/job/161540113885) | Configure Pages returned “Not Found”. GitHub skipped deployment. All cards are available in the repository. |

[Try the two displays and silent steps](https://github.com/hansschenker/rxjs-rku/blob/1b6fd12ce6780539c2c52ae86bdf3be01c27c22f/README.md#src-06--external-sources-and-legacy-emptynever-functions).

[Previous session](SRC-05.md) · [Operator and source plan](operator-implementation-plan.md) · [Teaching catalog](https://github.com/hansschenker/rxjs-rku/blob/main/cards/README.md)

Hans Schenker and OpenAI ChatGPT (Astra)
