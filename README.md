# RxJS RAG — Reactive Behavioral Retrieval

### API Index · Semantic Knowledge · Semantic Topology

**RxJS 7.8.2 · Semantic registry 0.31.0 · 28 December 2026**

## Current coverage

| Track | Reviewed names | Canonical RKUs | Exact aliases | Verified names within scope |
| --- | ---: | ---: | ---: | ---: |
| Pipeable operators | 114 / 114 | 110 | 4 | 113 |
| Sources and static APIs | 33 / 33 | 33 | 0 | 33 |

[**SRC-07 — Compatibility and Source Constants**](docs/SRC-07.md) completes the planned source track with `pairs`, `EMPTY` and `NEVER`. Compare call-time capture with subscription-time delivery and completion-only silence with an open silent connection.

[**SRC-06 — External Sources and Legacy Empty/Never Functions**](docs/SRC-06.md) compares two HTTP requests and one shared socket. Follow a 503 response through `ajax` and `fromFetch`, then check which listener closes a `webSocket` connection. Compare how `empty()` and `never()` control the next step of a sequential workflow.

[**SRC-05 — Static Routing, Connection and Error**](docs/SRC-05.md) shows how `race` chooses a feed, `partition` builds two independent views and `connectable` lets both attach before one sensor starts. Compare a failure from `throwError` with the continuation and teardown rules of `onErrorResumeNext`.

[**SRC-04 — Static Coordination**](docs/SRC-04.md) follows the same two inputs through `combineLatest`, `forkJoin`, `zip`, `merge` and `concat`. All five are static N → 1 combinators imported from `rxjs`. The completed SRC track covers 22 creation functions, two Observable constants, seven N → 1 combinations, one 1 → 2 split and one manually controlled shared connection.

[**SRC-03 — Time and Conditional Creation**](docs/SRC-03.md) compares `interval`, `timer`, `animationFrames`, `scheduled` and `iif`. Trace the first tick, distinguish a frame timestamp from elapsed time, and see which work a scheduler or a branch decision controls.

[**SRC-02 — Event, Callback and Resource Adapters**](docs/SRC-02.md) compares `fromEvent`, `fromEventPattern`, `bindCallback`, `bindNodeCallback` and `using`. See which connections install independent listeners, which share one result, and when a resource gets released. The [setup failure example](docs/SRC-02.md#when-does-a-resource-get-released) shows why the placement of `defer` matters.

[**SRC-01 — Basic source creation**](docs/SRC-01.md) covers `of`, `from`, `defer`, `generate` and `range`. It also records the corrected ownership of `refCount` and the synchronous boundaries of `switchMap`, `take`, `throttle` and `sample`. The [teaching catalog](https://github.com/hansschenker/rxjs-rku/blob/main/cards/README.md) has one card for each of the 143 RKUs.

The [inventory](docs/operator-implementation-plan.json) covers 253 of 365 qualified bindings. Counting names within each track gives 147 entries with 140 distinct spellings. Seven root names also have legacy pipeable declarations. The [sequenceEqual characterization](docs/OP-04.md) still reproduces an unequal-length false positive. It remains outside the verified count. Both planned tracks are now reviewed. The 143 canonical records describe public binding scopes, not 143 necessarily distinct default runtime behaviors: `empty()` returns `EMPTY` and `never()` returns `NEVER`, but neither factory is an exact function alias of its constant. The wider API index is not fully documented.

The RxJS Construction Engine needs explainable, machine-readable knowledge. RxJS RAG connects three independent knowledge dimensions and exposes them through a deterministic retrieval service. It retrieves evidence; it does not invent business requirements, select a globally unique implementation or execute generated workflows.

> Discover by Similarity. Select by Semantics. Compose by Rules. Verify by Specification.

```mermaid
flowchart TD
  API["API Index: what exists"] --> K["Versioned retrieval snapshot"]
  SEM["Semantic Knowledge: what it means"] --> K
  RST["Semantic Topology: how it relates"] --> K
  OST["Operator Semantic Template: seven perspectives"] --> SEM
  Q["LLM / Construction Engine: query and explicit constraints"] --> RET["Discover, constrain, expand, assemble"]
  K --> RET
  RET --> C["Candidates + discriminators + provenance"]
  C --> E["Construction Engine: interpret, specialize, compose, verify"]
```

## Three complementary knowledge dimensions

| Dimension | Source | Initial implementation |
| --- | --- | --- |
| API Index | [RxJS official API Index](https://rxjs.dev/api/index), pinned 7.8.2 public export files | 365 public export bindings across six entry points; 248 distinct syntactic declaration references |
| Semantic Knowledge | [rxjs-ops](https://github.com/hansschenker/rxjs-ops), [Operator Semantic Template](https://github.com/hansschenker/rxjs-ops/blob/main/templates/operator-semantic-template.md), [rxjs-operator-semantics](https://github.com/hansschenker/rxjs-operator-semantics) | 143 reviewed RKUs in seven perspectives and 111 imported operator fingerprints. Missing fingerprints are recorded per RKU. |
| Semantic Topology | [rxjs-semantic-topology](https://github.com/hansschenker/rxjs-semantic-topology) | 222 imported nodes and 683 directional edges |

The API registry is extracted from the six pinned source entry points (`rxjs`, `rxjs/operators`, `rxjs/testing`, `rxjs/ajax`, `rxjs/fetch`, `rxjs/webSocket`) and the root type-star export. The official index is a JavaScript-rendered documentation page; its full rendered entries have **not** yet been reconciled against the generated registry. Member APIs, deprecated/alias status and classification of most declaration kinds are not yet audited. Internal deep imports are excluded. A binding is an entry point plus exported name; distinct declaration references are not proof of distinct semantic entities. See the [source manifest](knowledge/source-manifest.json) for upstream blob identifiers and scope.

The pinned graph and profile snapshots remain unchanged. The local [dimension registry](knowledge/dimensions.json) supplies the provisional SRC strategies. The [SRC-01](docs/SRC-01.md#topology-evidence), [SRC-02](docs/SRC-02.md#coverage-and-verification), [SRC-03](docs/SRC-03.md#coverage-and-verification), [SRC-04](docs/SRC-04.md#coverage-and-verification), [SRC-05](docs/SRC-05.md#coverage-and-verification) [SRC-06](docs/SRC-06.md#coverage-and-verification) and [SRC-07](docs/SRC-07.md#coverage-and-verification) reports record the exact boundary of the imported graph evidence. OPS remains the intended long-term owner of the shared registry.

## Seven semantic perspectives

1. Semantic Identity
2. Semantic Vocabulary
3. Semantic Intentions
4. Domain Examples
5. Semantic Vector
6. Semantic Neighbors
7. Semantic Discriminators

The starter records distinguish **mergeMap / switchMap / concatMap / exhaustMap** and **scan / reduce**. OP-01 adds **map / filter / tap / ignoreElements / finalize**. Registry 0.2.0 distinguishes primary value action and observation hook policy; the six starter records are migrated without changing their original behavior. The semantic vector consists of named, interpretable properties, not opaque embeddings. The canonical RST strategy `VAL.Accumulate` covers both scan and reduce; the emission discriminator distinguishes the variants.

## Human-readable Reactive Knowledge Units

[rxjs-rku](https://github.com/hansschenker/rxjs-rku) is the human-readable companion to the canonical [rkus.json](knowledge/rkus.json). Its [behavior catalog](https://github.com/hansschenker/rxjs-rku/blob/main/cards/README.md) contains one card for every reviewed canonical RKU, with exactly ten technology-neutral card fields in fixed order: Primary family, Transformation, Topology, Input, Output, Control, Time dependency, Internal state, Sharing, Cancellation. The detailed behavioral contract is retained separately. RxJS 7.8.2 binding and source evidence are presented separately.

For every new or changed canonical record, the operator session must update the matching human-readable card, review the neutral presentation facets, pin the exact JSON commit/blob and run the catalog consistency check. Verified aliases link to their existing canonical card. Report both repository commits and any synchronization or verification blocker. The original ten-field template and the first 11 migrated cards were published at [rxjs-rku commit 50343dd](https://github.com/hansschenker/rxjs-rku/commit/50343dde06c4fb5b3e6d0d3e4c0b36f66d647963). The initial 11-record catalog was published at [rxjs-rku commit de01539](https://github.com/hansschenker/rxjs-rku/commit/de0153940b08e86d3ae760b23fa0f984147379bc). The RKU JSON remains canonical; no schema change or runtime verification is implied by generating a card.

## Run

Node.js 22.6+ for the optional TypeScript adapter. The JavaScript retrieval core and HTTP/CLI have no external runtime dependencies.

```sh
npm test
npm run query -- 'accumulate values'
npm run query -- 'accumulate values' '{"value.action":"accumulate","value.emissionPolicy":"per-source-next"}'
npm run query -- 'process requests' '{"concurrency.innerPolicy":"only-latest"}'
npm run query -- 'rxjs:merge'
npm run query -- 'rxjs/operators:merge'
npm run serve
```

```sh
curl -s http://127.0.0.1:8787/retrieve \
  -H 'content-type: application/json' \
  -d '{"query":"process requests","constraints":{"concurrency.innerPolicy":"only-latest"}}'
```

Expected: the scoped switchMap record, API bindings, existing fingerprint, graph context including `CON.Latest`, and evidence. Without the constraint, the generic request must remain ambiguous. A bare `merge` returns both candidates. Qualify it as `rxjs:merge` for the static function or `rxjs/operators:merge` for the legacy pipeable. Unreviewed bindings still return API-only context.

For RxJS and the typed adapter:
```sh
npm install
npm run typecheck
npm run test:rxjs
```

```ts
import { loadKnowledge } from './src/knowledge.mjs';
import { retrieve$ } from './src/reactive.ts';

const knowledge = loadKnowledge();
const result$ = retrieve$(knowledge, {
  query: 'accumulate values',
  constraints: { 'value.emissionPolicy': 'per-source-next' }
});
result$.subscribe(result => console.log(result.status));
```

The typed RxJS adapter describes a cold, synchronous retrieval computation; work begins on subscription. Each subscription emits its own result and completes or errors. No sharing or scheduling is introduced. Cancelling a synchronous computation cannot preempt CPU work already running. Keep the supplied knowledge snapshot read-only.

## Retrieval design

Exact API bindings and normalized phrase cues discover candidate records. With explicit constraints, all curated candidates (or the exact API scope) are checked, including candidates with no lexical phrase match. Rank by matched phrase count, then by a full normalized phrase match, then by stable ID. Ordinary uses of the prepositions of and from do not trigger source discovery. Apply constraints as exact comparisons within the stated scope. Expand the selected implementation's actual typed graph relationships and parent family, attach its API bindings, existing fingerprint and evidence. The returned context reports ambiguity, missing coverage, constraints and provenance. Text negation, parameter inference, physical cancellation and general natural-language understanding remain the responsibility of the LLM and RIM; a lexical hit is never an unconditional synonym.

See [LLM integration](docs/LLM.md) for request/response semantics. HTTP is local-only, not a hosted MCP deployment. The prototype uses a small dependency-free functional ECMAScript core with a TypeScript model and typed RxJS adapter, rather than introducing a vector engine or framework.

## OP-02 — Taking and early termination

OP-02 adds take, takeLast, takeUntil, takeWhile and first. Registry 0.3.0 adds `boundary.control` and scoped emission, trigger and termination values. Earlier records are explicitly not-classified for the new boundary dimension. The default/empty and inclusive variants are qualified rather than silently treated as identical. Canonical graph and profile snapshots are unchanged. [OP-02 report](docs/OP-02.md).

## OP-03 — Skipping and positional selection

OP-03 adds skip, skipLast, skipUntil, skipWhile and elementAt. Registry 0.4.0 extends boundary.control with opening, trailing exclusion and positional selection, and distinguishes count-lag output from time-based scheduling. Prior vectors migrate with their values intact; four Take/Skip pairs and first/elementAt gain bidirectional semantic links. The graph and profile snapshots remain unchanged. [OP-03 report](docs/OP-03.md).

## OP-04 — Memory, equality and adjacency

OP-04 adds distinct, distinctUntilChanged, distinctUntilKeyChanged, pairwise and sequenceEqual. Registry 0.5.1 adds `state.memoryPolicy`, `comparison.policy` and `comparison.lengthAgreement`; earlier records are explicitly not-classified on these dimensions, with previous values intact. Set membership differs from strict equality. Last emitted comparison reference differs from previous source input. Sequence comparison pairs by index, not time, and requires both completions for true, but the pinned 7.8.2 implementation can incorrectly report true for unequal lengths under particular completion order. See [counterexample and verification](docs/OP-04.md#known-implementation-discrepancy--sequenceequal). The imported graph/profile snapshots remain unchanged; sequenceEqual's missing fingerprint is explicit. [OP-04 report](docs/OP-04.md).

## OP-05 — Search and terminal selection

OP-05 adds find, findIndex, last, single and isEmpty. Registry 0.6.0 distinguishes decision point, result shape, absence and excess-match policies. [OP-05 report](docs/OP-05.md). Complete OP-xx before starting SO-xx.

## OP-06 — Terminal aggregation and predicates

OP-06 adds count, min, max, every and toArray. Registry 0.7.0 distinguishes aggregate operation, initialization, empty outcome, result shape, release policy and comparator tie policy. The generic scan/reduce fold profiles receive the new classifications. [OP-06 report](docs/OP-06.md).

## Reactive Completion Model (registry 0.8.0)

Before OP-07, all 36 reviewed RKUs were classified across four completion dimensions: origin, condition, action and knowledge. These distinguish the incoming completion event from output termination, preserve multiple-origin qualifications, and expose finality, absence, progression and ordinary forwarding. Previous vector values remain unchanged; the shared OPS template is updated. See [Reactive Completion Model](docs/reactive-completion-model.md).

## OP-07 — Boundary values, empty inputs and timeout

OP-07 adds defaultIfEmpty, throwIfEmpty, startWith, endWith and timeout. Registry 0.9.0 extends the completion model with boundary introduction and deadline policies, plus the source-inspected TimeoutInfo.lastValue diagnostic discrepancy. [OP-07 report](docs/OP-07.md).

## OP-08 — Higher-order flattening

OP-08 adds mergeAll, switchAll, concatAll, exhaustAll and combineLatestAll. Registry 0.10.0 distinguishes already-described inputs from projection at admission, connection activation, pending-input policy and coordination readiness. The four Map records receive the new classifications. The collect-before-connect barrier and empty-inner/never behavior are explicit. [OP-08 report](docs/OP-08.md).

## OP-09 — Combination and coordination

OP-09 adds combineLatestWith, withLatestFrom, zipWith, mergeWith and concatWith. Registry 0.11.0 distinguishes trigger ownership, payload retention, input connection order and fixed versus dynamic input sets. Readiness and completion remain separate; sole-array and zero-auxiliary edge cases are explicit. [OP-09 report](docs/OP-09.md).

## OP-10 — Higher-order state, grouping and expansion

OP-10 adds mergeScan, switchScan, expand, groupBy and zipAll. Registry 0.12.0 distinguishes feedback, state update, group lifetime and connector policy. Group-local sharing and duration control are explicitly qualified; recursive early-close behavior is characterized. [OP-10 report](docs/OP-10.md).

## OP-11 — Buffering and batch construction

OP-11 adds buffer, bufferCount, bufferTime, bufferToggle and bufferWhen. Registry 0.13.0 distinguishes opening, release, membership and empty-array behavior. Normal Data Source completion flushes active buffers; Control Source completion does not itself release. Systematic semantic vocabulary: batchSignal, batchCount, batchTime, batchToggle, batchWhen (actual RxJS API bindings unchanged). [OP-11 report](docs/OP-11.md).

## OP-12 — Windowing and Chunk construction

OP-12 adds window, windowCount, windowTime, windowToggle and windowWhen. Registry 0.14.0 adds shared Batch/Chunk boundary discriminators and window cancellation policies; systematic Chunk semantic names are distinct from RxJS bindings. [OP-12 report](docs/OP-12.md).

## OP-13 — Temporal gating I

OP-13 adds debounce, debounceTime, throttle, throttleTime and audit. Registry 0.15.0 distinguishes temporal control form, boundary initiation, busy arrivals, release and control completion. Throttle default leading-only vectors qualify other config variants explicitly. [OP-13 report](docs/OP-13.md).

## OP-14 — Temporal gating II and temporal shifting

OP-14 adds auditTime, sample, sampleTime, delay and delayWhen. Registry 0.16.0 distinguishes data-activated versus periodic/external gating and independent per-value shifting, sensitivity and scoped occurrence preservation. [OP-14 report](docs/OP-14.md).

## OP-19 — Compatibility: aliases, repetition and timeout

Three exact API aliases resolve to existing canonical RKUs; repeatWhen and timeoutWith add two canonical variants. Registry 0.21.0 extends persistent completion permission and fixed deadline replacement. [OP-19 report](docs/OP-19.md). [Initial CI](https://github.com/hansschenker/rxjs-rag/actions/runs/49115283886) passed 21/22 retrieval suites; the historical six-record projection still contained alias bindings pointing to omitted canonical records. The fixture was corrected to retain aliases whose canonical targets belong to the projection; no behavior vectors changed. [Corrected CI](https://github.com/hansschenker/rxjs-rag/actions/runs/49115320914) passed all 22 retrieval suites, 236/236 native RxJS tests (13 new OP-19 tests), and source TypeScript check. The persistent unsolicited repeatWhen permission overlap and timeout teardown-order characterizations passed. [98 synchronized cards](https://github.com/hansschenker/rxjs-rku/commit/6c8f0dce427858e1d18d1ddcbd443b7101999752) pin canonical commit dedf67d8b571dc9ca16c94e32538bafb46ec390a, JSON blob b2e1d8b569603b2e8a6c8ee3380cc6fe7dcc083d. Deterministic regeneration of all 98 cards and catalog index reproduced exact committed tree a596f5a090fb85e77ee80b14acea383a4509fbb3. [Catalog navigation/build and artifact upload](https://github.com/hansschenker/rxjs-rku/actions/runs/49115398835) passed; deployment remains blocked at Configure Pages. Prior sequenceEqual and timeout diagnostic limitations retained.

## OP-18 — Specialized projection and higher-order mapping

OP-18 adds mapTo, pluck, concatMapTo, mergeMapTo and switchMapTo. Registry 0.20.0 separates projection mode, output role and legacy result-selector availability. [OP-18 report](docs/OP-18.md). 
**OP-18 follow-up (2026-12-13):** [Native CI](https://github.com/hansschenker/rxjs-rag/actions/runs/49114495904) passed on the first run: 21/21 retrieval suites, 223/223 native tests (14 new OP-18 tests), and source TypeScript check. Fixed identity, nullish paths, subscription lifetimes, legacy result-selector arguments, live observation and Promise reuse are verified within the stated scope. [96 synchronized cards](https://github.com/hansschenker/rxjs-rku/commit/f96a562c8ef695ac8c859bb8a024c46493cac64a) pin canonical commit 8b9db015d2276b208d4131001dfb41b687cee0c2, JSON blob 034d0cb51278ce16ca2959d3037e47b626ca6ede. Deterministic regeneration of all 96 cards and catalog index reproduced the exact committed tree 1444149c9ea5fd99df93f924e261f88aa290959f. [Catalog navigation/build and artifact upload](https://github.com/hansschenker/rxjs-rku/actions/runs/49114570583) passed; Pages deployment blocked at Configure Pages. Prior known sequenceEqual discrepancy retained.

## OP-17 — Sharing and Notification Protocol

OP-17 adds share, shareReplay, connect, materialize and dematerialize. Registry 0.19.0 separates sharing scope, connector, activation, zero-consumer and terminal reset policies, and protocol representation. [OP-17 report](docs/OP-17.md). 
**OP-17 follow-up (2026-12-13):** [Initial CI](https://github.com/hansschenker/rxjs-rag/actions/runs/49111529669) passed 20 retrieval suites and source typecheck, with 208/209 runtime tests passing; one shareReplay assertion incorrectly expected a live subscriber to receive only the retained last value. [Corrected CI](https://github.com/hansschenker/rxjs-rag/actions/runs/49111661073) passed: 20/20 retrieval suites, 209/209 native tests (18 new OP-17 tests), source typecheck. The connect early-selector-close activation and dematerialize unknown-string-kind completion characterizations passed. [91 rendered cards](https://github.com/hansschenker/rxjs-rku/commit/12a39bb0424863efa236292d669666bb14d550ec) pin canonical commit a8f060d5f2f2379afd2455623f87f93f06faf635, JSON blob 863dc9ad8174a5513bd95557e3a9a82ede97342a. All 91 cards plus the catalog index were deterministically regenerated from the pinned JSON and committed presentation facets; rebuilding the tree with the 92 generated files returned exactly the original tree dd69c7ef6357cacc63fb892db139fd77e98c2743. [Catalog navigation/build and artifact upload](https://github.com/hansschenker/rxjs-rku/actions/runs/49111607802) passed; Pages deployment failed at Configure Pages. Prior known sequenceEqual discrepancy retained.

## OP-16 — Recovery and repetition

OP-16 adds catchError, retry, repeat, onErrorResumeNextWith and retryWhen. Registry 0.18.0 separates trigger, target, permission and budget. [OP-16 report](docs/OP-16.md). 
**OP-16 follow-up (2026-12-13):** [Native CI](https://github.com/hansschenker/rxjs-rag/actions/runs/49110968565) passed: 19/19 retrieval suites, 191/191 native tests (15 new OP-16 tests), source typecheck. Two characterization tests confirm teardown-triggered subsequent subscription effects with onErrorResumeNextWith and overlapping retryWhen attempts with unsolicited control next. [86 rendered cards](https://github.com/hansschenker/rxjs-rku/commit/8c5d03bd82b4ed24e51cf67305ef1ab62ec53cd8) pin canonical commit a5b041a81f44b7fc632ec0a86329badb16f1ca78, JSON blob e87b51158b9c87fc0130569ad47b6cce8097de96. Deterministic render checked one-to-one and the five new committed cards and catalog index compared exactly; full reread of all 86 committed card files was not completed because of connector call limits. [Catalog navigation/build and artifact upload](https://github.com/hansschenker/rxjs-rku/actions/runs/49110906463) passed; Pages deployment failed at Configure Pages. Prior known sequenceEqual discrepancy retained.

## OP-15 — Timing, scheduling and first notification

OP-15 adds timeInterval, timestamp, observeOn, subscribeOn and raceWith. Registry 0.17.0 distinguishes clock measurement, scheduling target, first-notification precedence and connected occurrence preservation. [OP-15 report](docs/OP-15.md).

## Validation and coverage

**OP-15 follow-up (2026-12-13):** [Native CI](https://github.com/hansschenker/rxjs-rag/actions/runs/49090739083) passed: 18/18 retrieval suites, 176/176 native RxJS tests (14 new OP-15 tests), and source TypeScript check. [81 synchronized cards](https://github.com/hansschenker/rxjs-rku/commit/b8bf0a902e020337c0edfd9c322d58e2e4ba1650) pin canonical JSON blob c0c3e77481203af50887049be3d8f334507b6a15; exact deterministic renderer output checked against all 82 committed Markdown blobs. [Catalog navigation/build](https://github.com/hansschenker/rxjs-rku/actions/runs/49090766802) passed; Pages deployment blocked at Configure Pages. 81 reviewed, 80 verified names under existing rule; 33 remain.

**OP-14 follow-up (2026-12-13):** [Native CI](https://github.com/hansschenker/rxjs-rag/actions/runs/49089794589) passed on the first run: 17/17 retrieval suites, 162/162 native RxJS tests (14 new OP-14 tests) and source TypeScript check. [76 synchronized cards](https://github.com/hansschenker/rxjs-rku/commit/3aa04d68b116076c4b595acd606e711d7112e6c2) pin canonical JSON blob a7fd09c380efdf1d1b2ac4e7facc13445116b485; exact renderer output verified against all 77 committed Markdown blobs. [Catalog navigation/build](https://github.com/hansschenker/rxjs-rku/actions/runs/49089850823) passed. Pages deployment blocked: Configure Pages returned Not Found. 76 reviewed RKUs, 38 names remain.

**OP-13 follow-up (2026-12-13):** [Native CI](https://github.com/hansschenker/rxjs-rag/actions/runs/49087785182) passed on the first run: 16/16 retrieval suites, 148/148 native RxJS tests (14 new OP-13 tests), and TypeScript source check. Verified quiet-boundary renewal, selected versus fixed scheduled controls, all four throttle flag combinations, audit versus trailing-throttle rearming, control completion without release, pending-value completion and teardown. [71 synchronized cards](https://github.com/hansschenker/rxjs-rku/commit/2f5563d84b76ea7a2d51b4f0eaa2ccd616183b04) pin canonical JSON blob baca86bc77d74ee68abc718284d65ed22792f2bc; [catalog navigation and production build](https://github.com/hansschenker/rxjs-rku/actions/runs/49087859819) passed. Pages deployment blocked: Configure Pages returned Not Found.

**OP-12 follow-up (2026-12-13):** [Native CI](https://github.com/hansschenker/rxjs-rag/actions/runs/49087013308) passed on the first run: 15/15 retrieval suites, 134/134 native RxJS tests (14 new OP-12 tests), and TypeScript source check. Verified shared boundary semantics, live delivery, windowCount empty trailing chunk, windowWhen control next and complete renewal, outer cancellation without inner terminal notifications, and windowToggle opening-error asymmetry. [66 synchronized cards](https://github.com/hansschenker/rxjs-rku/commit/ca580882fe59200b4e21ec5f10482b834210a651) pin canonical JSON blob 8125aa1d6007b407def7a82bc1d5a392fc699e58; [catalog navigation, semantic-name/reciprocal-link checks and production build](https://github.com/hansschenker/rxjs-rku/actions/runs/49087085989) passed. Pages deployment blocked: Configure Pages returned Not Found.

**OP-11 follow-up (2026-12-13):** [Native CI](https://github.com/hansschenker/rxjs-rag/actions/runs/49085009626) passed on the first run: thirteen retrieval groups, all 120 native RxJS runtime tests (thirteen new OP-11 tests), and TypeScript source check. Confirmed control next versus complete, count and duration membership, scheduled size release/restart, independent buffer openings and closing controls, final flush and cancellation. [61 synchronized cards](https://github.com/hansschenker/rxjs-rku/commit/06fa02ecc4f665cccb7ee752f7e452ade8886af6) pin canonical JSON blob 177b3aeef570713253c2cd9940898de8ccfb736c; exact renderer output matched all 61 cards and catalog index. [Catalog navigation/build](https://github.com/hansschenker/rxjs-rku/actions/runs/49085113327) passed. Pages deployment remains blocked (Configure Pages returned Not Found).

**OP-10 follow-up (2026-12-13):** [Native CI](https://github.com/hansschenker/rxjs-rag/actions/runs/49074251576) passed on the first run: twelve retrieval suites, all 107 native RxJS runtime tests (sixteen new OP-10 tests), and TypeScript source check. Confirmed overlapping versus serial state feedback, supersession without state rollback, recursive admission and the expand early-close characterization, group-local sharing and active-group lifetime leases, duration next/complete and group-local duration error, and zipAll collection and FIFO exhaustion. [56 synchronized cards](https://github.com/hansschenker/rxjs-rku/commit/2e6bbba5453cdba210e91e57547ff6f2eac7540d) pin canonical JSON blob a2a5de3f2d352804e6fbb5bb36b654a954f4d030; [catalog navigation/build](https://github.com/hansschenker/rxjs-rku/actions/runs/49074306732) passed. Pages deployment blocked by the existing unconfigured Pages site (Configure Pages returned Not Found).

**OP-09 follow-up (2026-12-13):** [Native CI](https://github.com/hansschenker/rxjs-rag/actions/runs/49073032491) passed on the first run: eleven retrieval suites, all 91 native RxJS runtime tests (twelve new OP-09 tests), and TypeScript source check. Confirmed trigger ownership, readiness, retention, input connection order, zip buffer exhaustion and both zero-auxiliary and sole-array edge cases. In RxJS 7.8.2 withLatestFrom() emits no values; combineLatestWith([1,2]) errors because the single array is treated as a list of ObservableInputs. [51 synchronized cards](https://github.com/hansschenker/rxjs-rku/commit/293e725744997523beb3b8b7944e1ffe386d2750) pin canonical JSON blob c12ce3c7f5d4213ee30c52589ca79f1d284ed004; [catalog navigation/build](https://github.com/hansschenker/rxjs-rku/actions/runs/49073089567) passed. Pages deployment blocked by the existing unconfigured Pages site (Configure Pages returned Not Found).

**OP-08 follow-up (2026-12-13):** [Native CI](https://github.com/hansschenker/rxjs-rag/actions/runs/49072392853) passed on the first run: ten retrieval suites, all 79 native RxJS runtime tests (twelve new OP-08 tests), and TypeScript source check. Verified projection/admission timing, subscription lifetimes, queue behavior and the outer-completion/readiness barrier. `combineLatestAll` with an empty and a never-completing inner remains open without emitting, as already characterized by upstream tests. [46 synchronized cards](https://github.com/hansschenker/rxjs-rku/commit/5a9fdb51aa128e21b35382f4d17f7c11020dd520) pin the exact canonical JSON blob ca1550ded08064ccf940011651868448d4f7958f; [catalog navigation/build](https://github.com/hansschenker/rxjs-rku/actions/runs/49072449677) passed. Pages deployment blocked by the existing unconfigured Pages site (Configure Pages returned Not Found).

**OP-07 follow-up (2026-12-13):** [Native CI](https://github.com/hansschenker/rxjs-rag/actions/runs/49071806145) passed on the first run: nine retrieval suites, all 67 native RxJS runtime tests (ten new OP-07 tests), and TypeScript source check. The timeout diagnostic characterization reproduced `lastValue: null` after a non-null emitted value, with `seen: 1`, for both the default error and custom replacement path. This is a confirmed scoped diagnostic discrepancy, not a deadline failure or a repair of upstream RxJS. [41 synchronized cards](https://github.com/hansschenker/rxjs-rku/commit/af7bb1f9f9a08d0a9127be8c71e366168c6a5e55) pin the exact canonical JSON blob 6844301a0f5c282b8e0ca29b9b9bb9b48661849d; [catalog navigation/build](https://github.com/hansschenker/rxjs-rku/actions/runs/49071854817) passed. Pages deployment remains blocked by site configuration (Configure Pages returned Not Found).

**RCM verification (2026-12-13):** [Native CI](https://github.com/hansschenker/rxjs-rag/actions/runs/49071220386) passed eight retrieval suites, 57/57 RxJS runtime tests (four new RCM tests), and source TypeScript typecheck. All 36 records classified, all 27 previous dimension values preserved. [36 synchronized cards](https://github.com/hansschenker/rxjs-rku/commit/01ff7bce63bb5f034ddc50d2dde3b2d1f2fd6a5c) pin the exact canonical JSON blob cd5ee97f42a9f2b9ca428286ebdb28121eed606c and present a separate four-field completion section. [Catalog CI](https://github.com/hansschenker/rxjs-rku/actions/runs/49071259945): navigation tests and VitePress production build passed. Pages deployment blocked by the existing unconfigured Pages site (Configure Pages returned Not Found). No operator coverage change; OP-07 remains next.

**OP-06 follow-up (2026-12-13):** [CI](https://github.com/hansschenker/rxjs-rag/actions/runs/49070089140) passed on the initial canonical commit: seven Node retrieval suites, all 53 native RxJS runtime tests (ten new OP-06 tests), and the TypeScript source check. [All 36 ten-field RKU cards](https://github.com/hansschenker/rxjs-rku/commit/f733232bb43989fcef4bec0ce475e6b1a78f35a2) are synchronized to canonical blob ffe318fc8ddce67b30a2c6df76dc046e2b0aad7c; [catalog navigation and build](https://github.com/hansschenker/rxjs-rku/actions/runs/49070131127) passed. Pages deployment remains blocked because the Pages site is not configured. The min/max empty-input behavior and later-arrival tie policy are confirmed; the every Boolean overload limitation is source-reviewed, not a new runtime discrepancy or a compiler test result. Reviewed scope is not universal proof.

**OP-05 follow-up (2026-12-13):** [Initial CI](https://github.com/hansschenker/rxjs-rag/actions/runs/49069299030) passed retrieval/typecheck and 42/43 runtime tests; the remaining assertion compared different error stack traces, not different behavior. [Corrected CI](https://github.com/hansschenker/rxjs-rag/actions/runs/49069380082) passed six Node retrieval suites, all 43 native RxJS runtime tests (seven new OP-05 tests), and the TypeScript source check. [All 31 ten-field RKU cards](https://github.com/hansschenker/rxjs-rku/commit/691a67160d3e6c496e779962708cfc801a4e18ce) are synchronized to canonical blob de860757a81cedd6cbed38fe0e61af915475e60c; [catalog navigation/build](https://github.com/hansschenker/rxjs-rku/actions/runs/49069343061) passed. Pages deployment remains blocked because the Pages site is not configured. Review is scoped, not universal proof.

**OP-04 follow-up (2026-12-12):** [Initial CI](https://github.com/hansschenker/rxjs-rag/actions/runs/48934773185) discovered a sequenceEqual unequal-length false positive. [Final CI](https://github.com/hansschenker/rxjs-rag/actions/runs/48934961961) passed all five retrieval suites, 36 RxJS runtime tests (ten new OP-04 tests including explicit characterization of the defect) and the TypeScript source check. This is not a claim of conformance to general sequence equality. [All 26 ten-field RKU cards](https://github.com/hansschenker/rxjs-rku/commit/a7de13fd1a0aa99ad2044df2d29dc5d9f33d75df) are synchronized; [catalog navigation and VitePress build](https://github.com/hansschenker/rxjs-rku/actions/runs/48935014398) passed. Pages deployment remains blocked by configuration. See [OP-04 report](docs/OP-04.md).

**OP-03 follow-up (2026-12-12):** [CI verification](https://github.com/hansschenker/rxjs-rag/actions/runs/48933986289) passed all four retrieval suites, 26 RxJS runtime tests (eight new OP-03 tests) and the TypeScript source check. [All 21 ten-field RKU cards](https://github.com/hansschenker/rxjs-rku/commit/4516dbb15340fc03a8857aa0467573d3c6ca29d0) are synchronized; [catalog navigation and VitePress build](https://github.com/hansschenker/rxjs-rku/actions/runs/48934086713) passed. Pages deployment remains blocked by site configuration. The canonical review status is retained; these results establish tested behavior, not exhaustive proof.

**2026-12-12 update:** [Baseline/OP-01 preflight](https://github.com/hansschenker/rxjs-rag/actions/runs/48932642123) and [OP-02 CI](https://github.com/hansschenker/rxjs-rag/actions/runs/48932903464) passed. Three retrieval suites, 18 RxJS runtime tests (seven new OP-02 tests) and the source TypeScript check succeeded. Earlier local DNS blocker is resolved through CI. [All 16 RKU cards](https://github.com/hansschenker/rxjs-rku/commit/144385783810aad19b3ce82cf17757e429d4360b) are synchronized; [catalog build and navigation tests](https://github.com/hansschenker/rxjs-rku/actions/runs/48933029919) passed, with Pages deployment blocked by site configuration. Canonical review status is retained; these results establish tested behavior, not exhaustive proof.

The six-record baseline (30 named assertions) passed on the exact retrieval core before OP-01. After migration, all 30 baseline assertions and 43 OP-01 assertions passed in the authoring JavaScript runtime against the expanded snapshot. The Node test suite reproduces them. See [OP-01 report](docs/OP-01.md). The pinned implementations and test cases for the five new operators were inspected; additional RxJS marble and lifecycle tests are supplied. Node integration, dependency installation, TypeScript compilation and RxJS runtime tests remain unverified; npm registry DNS was unavailable for OP-01. Run the commands above in the checkout to establish that baseline. No behavioral verification claim is made for all 111 imported legacy profiles. For exhaustMap, the older fingerprint's "every incoming value" wording is qualified by the reviewed fact that busy events never invoke project.

## Roadmap

| Milestone | Deliverable | Status |
| --- | --- | --- |
| RAG-01 | Three-dimensional source snapshot and six initial template-aligned RKUs | Prototype |
| RAG-02 | Deterministic discovery, policy constraints, graph context and local CLI/HTTP | Prototype |
| RAG-03 | Reconcile official API docs, versioned OPS registry and full declaration coverage; automate source synchronization | Planned |
| RAG-04 | Expand and verify semantic coverage; benchmark ambiguous and adversarial intentions | Planned |
| RAG-05 | RIM/RIL and Construction Engine integration | Planned |
| RAG-06 | MCP tools, secure deployment and optional embedding evaluation | Planned |

### Operator implementation sessions

[Five Operators per Session — development plan](docs/operator-implementation-plan.md) · [Machine-readable schedule](docs/operator-implementation-plan.json).

The two inventories are counted separately. See [current coverage](#current-coverage) and the [source track](docs/operator-implementation-plan.md#separate-source-and-static-combinator-track).

## Related projects

- [rxjs-ops](https://github.com/hansschenker/rxjs-ops) — inventory architecture and reusable Template.
- [rxjs-rku](https://github.com/hansschenker/rxjs-rku) — human-readable behavioral cards synchronized with canonical RKU JSON.
- [rxjs-vocabulary](https://github.com/hansschenker/rxjs-vocabulary) — canonical Topology / Family / Strategy / Parameterization.
- [rxjs-55-strategies](https://github.com/hansschenker/rxjs-55-strategies) — strategy contracts.
- [rxjs-operator-semantics](https://github.com/hansschenker/rxjs-operator-semantics) — fingerprints and operator behaviors.
- [rxjs-semantic-topology](https://github.com/hansschenker/rxjs-semantic-topology) — connected knowledge and relationships.
- [rxjs-rim](https://github.com/hansschenker/rxjs-rim) and [rxjs-ril](https://github.com/hansschenker/rxjs-ril) — structured intention.
- [rxjs-cse](https://github.com/hansschenker/rxjs-cse) — knowledge-guided construction and verification.
- [rxjs-cse-plan](https://github.com/hansschenker/rxjs-cse-plan) — wider architecture and milestones.

## Contributors

Hans Schenker — project direction, RxJS domain knowledge and collaborative design.  
OpenAI ChatGPT (GPT-6.2) — co-author and AI-assisted architecture, semantic records, retrieval implementation, test design and documentation. Project-level attribution, not an assertion of a GitHub account.

**What exists. What it means. How it is connected.**

**OP-11 semantic naming follow-up (2026-12-13):** [Verification](https://github.com/hansschenker/rxjs-rag/actions/runs/49086396000) passed: 14/14 retrieval suites (one additional semantic-name suite), 120/120 native RxJS tests and source TypeScript check. All five Batch names and bufferSignal resolve to the correct reviewed RKU without fabricated API exports. All 51 semantic dimension values, evidence, IDs and API bindings remain unchanged. [61 regenerated cards](https://github.com/hansschenker/rxjs-rku/commit/cb5a34a09adfe6c88c7d26913d2fdf7430f2d213) pin canonical JSON blob f54be470b8b34a4205204889e591780aca91e638; the deterministic renderer was executed on the pinned source, and [catalog navigation, semantic-name visibility and production build](https://github.com/hansschenker/rxjs-rku/actions/runs/49086434656) passed. Pages deployment blocked: Configure Pages returned Not Found. Coverage remains 61/114; OP-12 is next.

## OP-20 — Explicit Activation and Multicasting

Five canonical variants distinguish manual activation and connector retention. API deprecation is metadata, not semantic exclusion in pinned 7.8.2. [Report](docs/OP-20.md). [Native CI](https://github.com/hansschenker/rxjs-rag/actions/runs/49116186390) passed 23 retrieval suites, 248 runtime tests and typecheck. [103 synchronized cards](https://github.com/hansschenker/rxjs-rku/commit/7cd99cf24c365af30c32d26ea74a805330920d7d); exact deterministic regeneration and [catalog build](https://github.com/hansschenker/rxjs-rku/actions/runs/49116322818) passed. OP-21 next.

## OP-21 — Pipeable Combination Operators

Five legacy pipeable combinations and modern With forms share core coordination but differ in qualified public parameterization. 111/114 reviewed names, 108 canonical RKUs, registry 0.23.0; scoped verification passed. [Report](docs/OP-21.md). The root functions have separate records in [SRC-04](docs/SRC-04.md) and [SRC-05](docs/SRC-05.md).

**OP-21 verification (2026-12-13):** [Native CI](https://github.com/hansschenker/rxjs-rag/actions/runs/49117049029) passed 24/24 retrieval suites, 261/261 native RxJS tests (13 new OP-21 tests), and source TypeScript check. The zip auxiliary-array mismatch, race list normalization, scheduler admission, capacity and cancellation characterizations passed. [108 synchronized cards](https://github.com/hansschenker/rxjs-rku/commit/f8652a2291bce20e2d6abe54f79bc50f452e8694) pin [canonical commit](https://github.com/hansschenker/rxjs-rag/commit/aee5517a7901b081aa0d4d7166a6558057cb4119), JSON blob 25c393c26e59b1fe6ac8139fc36da9e56f301149. The exact committed renderer independently regenerated 108 cards and catalog index; the resulting Git tree equals 71c02f05349bad2a907aa396ccd29c1d14c5e56f. [Catalog navigation, production build and artifact upload](https://github.com/hansschenker/rxjs-rku/actions/runs/49117124719) passed. Pages deployment failed at Configure Pages; the existing site configuration blocker remains. Prior sequenceEqual and timeout diagnostic limitations retained.

## OP-22 — Final pipeable operator coverage

[Report](docs/OP-22.md). 114/114 reviewed names, 110 canonical RKUs, four exact aliases. Registry 0.24.0. Native verification and catalog synchronization passed; source/static track remains separate.

**OP-22 final verification (2026-12-13):** [Initial native CI](https://github.com/hansschenker/rxjs-rag/actions/runs/49118586540) exposed the synchronous refCount initial-activation caveat (upstream [1,2,3], downstream [1]); revised characterization preserves it. [Final native CI](https://github.com/hansschenker/rxjs-rag/actions/runs/49118689556) passed 25/25 retrieval suites, 272/272 runtime tests (11 new OP-22 cases), and source TypeScript check. [110 synchronized cards](https://github.com/hansschenker/rxjs-rku/commit/e998c12ca5f7bafef48c781ce0dc7b1e867e5382) pin [canonical commit](https://github.com/hansschenker/rxjs-rag/commit/e77815da4b61260789cc7cf0d3f53fc3a3bd49cd), JSON blob ebc9fcab05a8363115a23a9aec3dfff51e5e79c8. Exact committed renderer independently regenerated 110 cards and catalog index; Git tree b871c3a0c1e7df258db07116e4954ae24b34283c matched. [Catalog navigation, production build and artifact upload](https://github.com/hansschenker/rxjs-rku/actions/runs/49118749962) passed; Pages Configure Pages failed and deploy skipped. 114/114 reviewed names, 110 canonical RKUs, four aliases, 113 verified names under scoped rule (sequenceEqual characterization excluded), 0 remaining. Complete pipeable operator track; source/static track SRC-01–07 remains planned. Prior timeout diagnostic and qualified implementation limitations retained.
