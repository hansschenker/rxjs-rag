# RxJS RAG — Five Operators per Session

**Target:** RxJS 7.8.2 · **Plan created:** 2026-12-09

> One operator. One canonical semantic identity. Seven perspectives. Discover by Similarity. Select by Semantics. Compose by Rules. Verify by Specification.

## Purpose and scope

Implement operator **knowledge** (not the RxJS runtime implementation): five public operator entries per working session using the [Operator Semantic Template](https://github.com/hansschenker/rxjs-ops/blob/main/templates/operator-semantic-template.md). Organize by related behavior so that neighbors and discriminators can be developed together.

The pinned [root exports](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/index.ts) (Operators section) contain 107 function names; [rxjs/operators exports](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/operators/index.ts) contain 113. Their union contains **114 public pipeable names**, including legacy and alias names. Six starter RKUs and 22 operator sessions covered all 114 names. This is source-derived coverage, not the count of all RxJS API entities or unique behaviors. The rendered [official API Index](https://rxjs.dev/api/index) has not yet been fully reconciled.

Modern operators are prioritized; compatibility entries are documented with their actual deprecation and migration evidence. Do not confuse a deprecated overload or import path with a deprecated operator. Resolve verified aliases to the existing canonical RKU instead of duplicating behavioral facts; count alias-name coverage separately from unique RKUs. Preserve distinct qualified API bindings for same-name creation and pipeable functions. Classes, members, types, sinks and utilities are outside the operator and source tracks.

## Starting baseline

The initial six were `mergeMap`, `switchMap`, `concatMap`, `exhaustMap`, `scan` and `reduce`. The [baseline fixture](../test/retrieval.test.mjs) retains the original six-record checks independently of later additions.

## Pipeable operator sessions

| Session | Behavioral focus | Five operator entries | Planned cumulative names |
| --- | --- | --- | ---: |
| OP-01 | Projection, filtering and observation | `map`, `filter`, `tap`, `ignoreElements`, `finalize` | 11/114 |
| OP-02 | Taking and early termination | `take`, `takeLast`, `takeUntil`, `takeWhile`, `first` | 16/114 |
| OP-03 | Skipping and positional selection | `skip`, `skipLast`, `skipUntil`, `skipWhile`, `elementAt` | 21/114 |
| OP-04 | Memory, equality and adjacency | `distinct`, `distinctUntilChanged`, `distinctUntilKeyChanged`, `pairwise`, `sequenceEqual` | 26/114 |
| OP-05 | Search and terminal selection | `find`, `findIndex`, `last`, `single`, `isEmpty` | 31/114 |
| OP-06 | Terminal aggregation and predicates | `count`, `min`, `max`, `every`, `toArray` | 36/114 |
| OP-07 | Boundary values, empty inputs and timeout | `defaultIfEmpty`, `throwIfEmpty`, `startWith`, `endWith`, `timeout` | 41/114 |
| OP-08 | Higher-order flattening | `mergeAll`, `switchAll`, `concatAll`, `exhaustAll`, `combineLatestAll` | 46/114 |
| OP-09 | Combination and coordination | `combineLatestWith`, `withLatestFrom`, `zipWith`, `mergeWith`, `concatWith` | 51/114 |
| OP-10 | Higher-order state, grouping and expansion | `mergeScan`, `switchScan`, `expand`, `groupBy`, `zipAll` | 56/114 |
| OP-11 | Buffering | `buffer`, `bufferCount`, `bufferTime`, `bufferToggle`, `bufferWhen` | 61/114 |
| OP-12 | Windowing | `window`, `windowCount`, `windowTime`, `windowToggle`, `windowWhen` | 66/114 |
| OP-13 | Temporal gating I | `debounce`, `debounceTime`, `throttle`, `throttleTime`, `audit` | 71/114 |
| OP-14 | Temporal gating II and delay | `auditTime`, `sample`, `sampleTime`, `delay`, `delayWhen` | 76/114 |
| OP-15 | Timing, scheduling and first notification | `timeInterval`, `timestamp`, `observeOn`, `subscribeOn`, `raceWith` | 81/114 |
| OP-16 | Recovery and repetition | `catchError`, `retry`, `repeat`, `onErrorResumeNextWith`, `retryWhen` | 86/114 |
| OP-17 | Sharing and notification protocol | `share`, `shareReplay`, `connect`, `materialize`, `dematerialize` | 91/114 |
| OP-18 | Compatibility: projection and higher-order mapping | `mapTo`, `pluck`, `concatMapTo`, `mergeMapTo`, `switchMapTo` | 96/114 |
| OP-19 | Compatibility: aliases, repetition and timeout | `combineAll`, `exhaust`, `flatMap`, `repeatWhen`, `timeoutWith` | 101/114 |
| OP-20 | Explicit Activation and Multicasting | `multicast`, `publish`, `publishBehavior`, `publishLast`, `publishReplay` | 106/114 |
| OP-21 | Pipeable Combination Operators | `combineLatest`, `concat`, `merge`, `race`, `zip` | 111/114 |
| OP-22 | Compatibility: connection, recovery and partition | `refCount`, `onErrorResumeNext`, `partition` + re-review `scan`, `reduce` | 114/114 |

OP-01 through OP-21 schedule five new names each. OP-22 schedules the remaining three new names and re-reviews scan and reduce to retain five work slots. The plan covers every name in the pinned export union exactly once, excluding the six existing names. Cumulative values are targets, not completed coverage.

### Discriminator focus by session

| Session | Questions to resolve |
| --- | --- |
| OP-01 | Project versus select versus observe; suppress next versus run teardown. |
| OP-02 | Count, completion, notifier next, predicate and first match; distinguish empty-source outcomes. |
| OP-03 | Count, trailing exclusion, opening gate, predicate and index. |
| OP-04 | All-seen keys versus last emitted key versus consecutive pair versus sequence comparison. |
| OP-05 | First match, index, final match, uniqueness and emptiness; success, empty and error outcomes. |
| OP-06 | Terminal result shape, short-circuiting, seed/empty behavior and retained memory; compare reduce and scan. |
| OP-07 | Leading/trailing values, empty completion fallback/error, and elapsed-time boundaries. |
| OP-08 | Already-described inners, connection policy and completion barrier; compare the four existing mapping RKUs. |
| OP-09 | Trigger ownership, readiness, positional pairing, overlap and sequential subscription. |
| OP-10 | State feedback, inner cancellation, recursive expansion, keyed groups and higher-order pairing. |
| OP-11 | Closing notifier, count/stride, duration, openings/closings, regenerated closing; array emission and flush semantics. |
| OP-12 | Live inner streams rather than arrays; opening, closing and downstream subscription timing. |
| OP-13 | Silence versus suppression window versus trailing release; duration selector versus fixed duration. |
| OP-14 | Window end, external sampling trigger, periodic sampling, fixed/dynamic notification delay. |
| OP-15 | Annotate time versus schedule delivery versus schedule subscription versus select first-notifying source. |
| OP-16 | Replacement versus re-subscription, error versus completion triggers, notifier policy and sequential fallback; compatibility review for retryWhen. |
| OP-17 | Connection ownership, replay/reset policy, scoped sharing and notification/value conversion. |
| OP-18 | Deprecated/specialized forms, parameterization and migration to modern projections. |
| OP-19 | Resolve aliases to canonical behavior; document notifier repetition and timeout replacement migration. |
| OP-20 | Separate activation, observation, ownership, connector retention, terminal behavior and connector generations. |
| OP-21 | Qualify these rxjs/operators entries; distinguish same-name root creation/combinator functions and modern With forms. |
| OP-22 | Connection lifetime, alias or legacy recovery form, and partition topology; audit two starter RKUs to fill the five work slots. |

## Repeatable five-entry session workflow

1. **Intuition:** choose the next pending session; describe the reactive responsibilities, source notifications and intended behavior in plain language. Inspect each pinned API declaration, implementation, tests and any existing semantic profiles. Identify deprecation/alias status and parameter-dependent variants.
2. **Specification:** complete all seven Template perspectives (identity, vocabulary, intentions, domain examples, vector, neighbors, discriminators). Include at least three contextual intention formulations, one domain example, explicit scope and source references, at least one contrasting neighbor, and positive/exclusion/ambiguity rules.
3. **Connection:** link the correct API binding(s), canonical vocabulary/strategy IDs, actual topology relationships and existing semantic profile. If a relationship/profile is missing, record the gap and resolve it in the authoritative repository or explicitly support unresolved evidence in the retrieval schema. Never manufacture a link just to satisfy validation.
4. **Verification:** add exact lookup, intention discovery, positive constraint, incompatible constraint and ambiguity/discriminator tests. Add at least one observable behavior trace and relevant edge cases for each non-alias operator; test empty input, completion, errors, cancellation, scheduling, sharing, reentrancy or concurrency where relevant. For aliases, test canonical resolution and matching behavior. Use RxJS 7.8.2 TestScheduler where applicable. Run regression tests, type checking and RxJS tests; do not claim verification for unexecuted tests.
5. **Delivery:** update versioned RKU data, the dimension registry if required, source references, test cases, plan status and README coverage. Validate the inventory and relationships, record test outcomes, and commit the session coherently with contributor attribution. If fewer than five pass the acceptance criteria, leave the others pending or blocked rather than marking the session complete.

6. **Human-readable RKU delivery:** for every new or changed canonical RKU in `knowledge/rkus.json`, update its matching card in [rxjs-rku](https://github.com/hansschenker/rxjs-rku) as part of the same working session. Review the ten RKU card fields in fixed order (Primary family, Transformation, Topology, Input, Output, Control, Time dependency, Internal state, Sharing, Cancellation); keep intention, detailed behavior, decision, completion, failure and evidence separate, pin the canonical source commit/blob, render and check the catalog. Verified aliases link to the canonical card; do not duplicate behavioral facts. Link the cards in the session report and report both repository commits. If the card or consistency check is blocked, report the mismatch; do not mark dual-representation delivery complete. This applies to the source/static-combinator track as well. The catalog renderer may need topology/qualified-name adaptations when that track begins.

### Dimension registry and ownership

The [current registry](../knowledge/dimensions.json) covers 140 reviewed records, including 21 provisional creation strategies, seven static combinations and two static helpers. Introduce additional dimensions/values as required by a family (e.g. cardinality, predicate behavior, readiness, notification triggers, buffer/window policies). Version schema changes, migrate previous records, and preserve the distinction between false, unknown, notApplicable and unspecified query constraints. Represent parameter-dependent behavior with scope/conditions rather than one misleading vector. Keep graph and operator-profile snapshots read-only; fix authoritative sources in rxjs-semantic-topology or rxjs-operator-semantics, then synchronize. The OPS Template remains the common contract; the RAG-local curated records/registry are provisional until OPS owns them.

### Definition of done for each operator name

| Gate | Acceptance evidence |
| --- | --- |
| API Index | Correct qualified API identity, declaration, version, alias/deprecation status and import paths |
| Semantic Knowledge | All applicable Template perspectives with scoped behavior, discriminators and provenance; or evidence-backed alias mapping to a canonical RKU |
| Semantic Topology | Valid references, relationship direction and family/strategy mapping; unresolved gaps explicit |
| Retrieval | Exact and intention discovery; compatible/incompatible constraints; ambiguity remains visible even with a result limit |
| Behavioral verification | Pinned source and test evidence, passing applicable tests and recorded scope; otherwise reviewed/blocked, not verified |
| Human-readable RKU | Matching reviewed card or canonical alias link in rxjs-rku; exact source snapshot and consistency-check outcome recorded |
| Progress | Update status, actual coverage and commit reference; no duplicate canonical identities |

Track **reviewed/verified name coverage**, **unique canonical RKUs**, and **runtime verification coverage** separately. A session can be reviewed while test execution is pending; it is not verified until the checks run successfully. Do not represent a semantic match as proof of a globally unique or correct workflow.

## Separate source and static-combinator track

After the pipeable track, apply the shared Entity Semantic Template (specialized for source creation or static combination) to the following pinned public functions and constants. These entries have different source topologies and must not be merged with the legacy pipeable functions of the same name. This track contains 31 functions and 2 constants, with six full batches and a final three-entry batch. It is additional to the 22 pipeable sessions.

| Session | Behavioral focus | Public entries |
| --- | --- | --- |
| [SRC-01](SRC-01.md) | Basic source creation · reviewed and tested | `of`, `from`, `defer`, `generate`, `range` |
| [SRC-02](SRC-02.md) | Event, callback and resource adapters · reviewed and tested | `fromEvent`, `fromEventPattern`, `bindCallback`, `bindNodeCallback`, `using` |
| [SRC-03](SRC-03.md) | Time and conditional creation · reviewed and tested | `interval`, `timer`, `animationFrames`, `scheduled`, `iif` |
| [SRC-04](SRC-04.md) | Static coordination · reviewed and tested | `combineLatest`, `forkJoin`, `zip`, `merge`, `concat` |
| [SRC-05](SRC-05.md) | Static routing, connection and error · reviewed and tested | `race`, `partition`, `onErrorResumeNext`, `connectable`, `throwError` |
| [SRC-06](SRC-06.md) | External sources and legacy empty/never functions · reviewed and tested | `ajax`, `fromFetch`, `webSocket`, `empty`, `never` |
| SRC-07 | Compatibility and source constants | `pairs`, `EMPTY`, `NEVER` |

## Progress and next session

**28 December 2026** · 110 pipeable behaviors plus four exact aliases cover 114 names. 113 have scoped verification. The [sequenceEqual discrepancy](OP-04.md) remains open. [SRC-01](SRC-01.md), [SRC-02](SRC-02.md) and [SRC-03](SRC-03.md) cover fifteen creation functions. [SRC-04](SRC-04.md) adds five static combinators. [SRC-05](SRC-05.md) adds two combinations, two helpers and one error source. [SRC-06](SRC-06.md) adds three transport adapters and two deprecated functions. All 30 source and static names have scoped verification, bringing the total to 140 canonical RKUs. **SRC-07** is the final planned batch. Track the three remaining bindings `pairs`, `EMPTY` and `NEVER` separately from the two lowercase functions.

## Historical session notes

- Machine-readable schedule: [operator-implementation-plan.json](operator-implementation-plan.json).
- Human-readable catalog (OP-04 historical baseline): [26/26 canonical RKU cards](https://github.com/hansschenker/rxjs-rku/blob/main/cards/README.md) published for the reviewed baseline and OP-01 through OP-04; [catalog commit](https://github.com/hansschenker/rxjs-rku/commit/a7de13fd1a0aa99ad2044df2d29dc5d9f33d75df).
- Baseline: 6 reviewed pipeable records; runtime verification suite passed in CI.
- **OP-01 reviewed (2026-12-11):** 5 additional RKUs; 11/114 reviewed names. 30 baseline and 43 expanded retrieval assertions passed in the authoring JavaScript runtime; Node/TypeScript/RxJS verification suite subsequently passed on 2026-12-12 ([preflight](https://github.com/hansschenker/rxjs-rag/actions/runs/48932642123)). See [OP-01 report](OP-01.md).
- **OP-02 reviewed (2026-12-12):** five additional RKUs; 16/114 reviewed names. Boundary registry 0.3.0 and retrieval regressions checked; [CI passed](https://github.com/hansschenker/rxjs-rag/actions/runs/48932903464) (3 retrieval suites, 18 runtime tests, source typecheck); [catalog build passed](https://github.com/hansschenker/rxjs-rku/actions/runs/48933029919) but Pages deployment requires repository configuration. See [OP-02 report](OP-02.md). 
- **OP-03 reviewed (2026-12-12):** five additional RKUs; 21/114 reviewed names. Registry 0.4.0 and retrieval regressions checked; [CI passed](https://github.com/hansschenker/rxjs-rag/actions/runs/48933986289) (4 retrieval suites, 26 runtime tests, source typecheck); [catalog build passed](https://github.com/hansschenker/rxjs-rku/actions/runs/48934086713) but Pages deployment requires repository configuration. See [OP-03 report](OP-03.md). 
- **OP-04 reviewed (2026-12-12):** five additional RKUs; 26/114 reviewed names. Registry 0.5.1 adds memory/comparison discriminators and a known sequenceEqual length discrepancy; [initial CI](https://github.com/hansschenker/rxjs-rag/actions/runs/48934773185) reproduced the false positive. [Final CI](https://github.com/hansschenker/rxjs-rag/actions/runs/48934961961) passed (5 retrieval suites, 36 runtime tests including explicit characterization, source typecheck); [catalog build passed](https://github.com/hansschenker/rxjs-rku/actions/runs/48935014398) but Pages deployment requires configuration. sequenceEqual does not conform to general length-sensitive equality. See [OP-04 report](OP-04.md). Next scheduled new-name session: **OP-05 — find, findIndex, last, single, isEmpty**, following the scoped characterization/verification gate.
- Planned: 22 pipeable sessions plus 7 source/static sessions. Session cadence is user-driven; no fixed calendar or background execution is assumed.

## Related repositories

- [rxjs-ops](https://github.com/hansschenker/rxjs-ops) — semantic Template and API/coverage architecture.
- [rxjs-operator-semantics](https://github.com/hansschenker/rxjs-operator-semantics) — existing operator fingerprints.
- [rxjs-semantic-topology](https://github.com/hansschenker/rxjs-semantic-topology) — canonical graph relationships.
- [rxjs-vocabulary](https://github.com/hansschenker/rxjs-vocabulary) — canonical topology, families, strategies and parameterization.
- [rxjs-cse](https://github.com/hansschenker/rxjs-cse) — downstream consumer of retrieved knowledge.

**Contributors:** Hans Schenker — project direction and reactive domain concepts; OpenAI ChatGPT (GPT-6.2) — co-author, session planning and verification design.

- **OP-05 reviewed (2026-12-13):** 31/114 reviewed names; registry 0.6.0. [CI passed](https://github.com/hansschenker/rxjs-rag/actions/runs/49069380082) (6 retrieval suites, 43 native runtime tests, source typecheck). [31-card catalog](https://github.com/hansschenker/rxjs-rku/commit/691a67160d3e6c496e779962708cfc801a4e18ce) synchronized; [navigation and build passed](https://github.com/hansschenker/rxjs-rku/actions/runs/49069343061), Pages deployment still requires site configuration. Initial error-stack assertion defect documented and fixed. See [OP-05](OP-05.md). Next OP-06. Complete OP-xx before SO-xx.

- **OP-06 reviewed (2026-12-13):** 36/114 reviewed names; registry 0.7.0. [CI passed](https://github.com/hansschenker/rxjs-rag/actions/runs/49070089140) (7 retrieval suites, 53 native runtime tests, source typecheck). [36-card catalog](https://github.com/hansschenker/rxjs-rku/commit/f733232bb43989fcef4bec0ce475e6b1a78f35a2) synchronized; [navigation and build passed](https://github.com/hansschenker/rxjs-rku/actions/runs/49070131127), Pages deployment still requires site configuration. See [OP-06](OP-06.md). Next OP-07. Complete OP-xx before SO-xx.

- **Reactive Completion Model (2026-12-13), between OP-06 and OP-07:** registry 0.8.0 adds four completion dimensions to all 36 existing RKUs. See [model and classification](reactive-completion-model.md). No change to operator coverage or planned batch sequence. Use the completion dimensions for subsequent reviewed profiles, explicitly qualify multiple origins and parameter variants. [Native CI passed](https://github.com/hansschenker/rxjs-rag/actions/runs/49071220386) (8 retrieval suites, 57 runtime tests, source typecheck). [36 synchronized cards](https://github.com/hansschenker/rxjs-rku/commit/01ff7bce63bb5f034ddc50d2dde3b2d1f2fd6a5c); [catalog CI](https://github.com/hansschenker/rxjs-rku/actions/runs/49071259945): navigation and production build passed. Pages deployment blocked by the existing unconfigured Pages site (Configure Pages returned Not Found).

- **OP-07 reviewed (2026-12-13):** 41/114 reviewed names; registry 0.9.0. [CI passed](https://github.com/hansschenker/rxjs-rag/actions/runs/49071806145) (9 retrieval suites, 67 native tests including timeout diagnostic characterization, source typecheck). [41-card catalog](https://github.com/hansschenker/rxjs-rku/commit/af7bb1f9f9a08d0a9127be8c71e366168c6a5e55) synchronized; [navigation/build passed](https://github.com/hansschenker/rxjs-rku/actions/runs/49071854817), Pages deployment blocked by site configuration. See [OP-07](OP-07.md). Next OP-08. Complete OP-xx before SO-xx.

- **OP-08 reviewed (2026-12-13):** 46/114 reviewed names; registry 0.10.0. [CI passed](https://github.com/hansschenker/rxjs-rag/actions/runs/49072392853) (10 retrieval suites, 79 native tests, source typecheck). [46-card catalog](https://github.com/hansschenker/rxjs-rku/commit/5a9fdb51aa128e21b35382f4d17f7c11020dd520) synchronized; [navigation/build passed](https://github.com/hansschenker/rxjs-rku/actions/runs/49072449677). Pages deployment blocked by the existing unconfigured Pages site (Configure Pages returned Not Found). See [OP-08](OP-08.md). Next OP-09. Complete OP-xx before SO-xx.

- **OP-09 reviewed (2026-12-13):** 51/114 reviewed names; registry 0.11.0. [CI passed](https://github.com/hansschenker/rxjs-rag/actions/runs/49073032491) (11 retrieval suites, 91 native tests, source typecheck). [51-card catalog](https://github.com/hansschenker/rxjs-rku/commit/293e725744997523beb3b8b7944e1ffe386d2750) synchronized; [navigation/build passed](https://github.com/hansschenker/rxjs-rku/actions/runs/49073089567). Pages deployment blocked by the existing unconfigured Pages site (Configure Pages returned Not Found). See [OP-09](OP-09.md). Next OP-10. Complete OP-xx before SO-xx.

- **OP-10 reviewed (2026-12-13):** 56/114 reviewed names; registry 0.12.0. [CI passed](https://github.com/hansschenker/rxjs-rag/actions/runs/49074251576) (12 retrieval suites, 107 native tests, source typecheck). [56-card catalog](https://github.com/hansschenker/rxjs-rku/commit/2e6bbba5453cdba210e91e57547ff6f2eac7540d) synchronized; [navigation/build passed](https://github.com/hansschenker/rxjs-rku/actions/runs/49074306732). Pages deployment blocked by the existing unconfigured Pages site (Configure Pages returned Not Found). See [OP-10](OP-10.md). Next OP-11. Complete OP-xx before SO-xx.

- **OP-11 reviewed (2026-12-13):** 61/114 reviewed names; registry 0.13.0. [CI passed](https://github.com/hansschenker/rxjs-rag/actions/runs/49085009626) (13 retrieval groups, 120 native tests, source typecheck). [61-card catalog](https://github.com/hansschenker/rxjs-rku/commit/06fa02ecc4f665cccb7ee752f7e452ade8886af6) synchronized and all 62 rendered files match committed blobs; [navigation/build passed](https://github.com/hansschenker/rxjs-rku/actions/runs/49085113327). Pages deployment blocked (Configure Pages returned Not Found). See [OP-11](OP-11.md). Next OP-12 (windowing). Complete OP-xx before SO-xx.

- **OP-11 semantic naming follow-up (2026-12-13):** [Verification](https://github.com/hansschenker/rxjs-rag/actions/runs/49086396000) passed: 14/14 retrieval suites (one additional semantic-name suite), 120/120 native RxJS tests and source TypeScript check. All five Batch names and bufferSignal resolve to the correct reviewed RKU without fabricated API exports. All 51 semantic dimension values, evidence, IDs and API bindings remain unchanged. [61 regenerated cards](https://github.com/hansschenker/rxjs-rku/commit/cb5a34a09adfe6c88c7d26913d2fdf7430f2d213) pin canonical JSON blob f54be470b8b34a4205204889e591780aca91e638; the deterministic renderer was executed on the pinned source, and [catalog navigation, semantic-name visibility and production build](https://github.com/hansschenker/rxjs-rku/actions/runs/49086434656) passed. Pages deployment blocked: Configure Pages returned Not Found. Coverage remains 61/114; OP-12 is next.

- **OP-12 reviewed (2026-12-13):** 66/114 reviewed names; registry 0.14.0. [CI passed](https://github.com/hansschenker/rxjs-rag/actions/runs/49087013308) (15 retrieval suites, 134 native tests, source typecheck). [66-card catalog](https://github.com/hansschenker/rxjs-rku/commit/ca580882fe59200b4e21ec5f10482b834210a651) synchronized; [navigation/build passed](https://github.com/hansschenker/rxjs-rku/actions/runs/49087085989). Pages deployment blocked: Configure Pages returned Not Found. See [OP-12](OP-12.md). Next OP-13. Complete OP-xx before SO-xx.

- **OP-13 reviewed (2026-12-13):** 71/114 reviewed names; registry 0.15.0. [CI passed](https://github.com/hansschenker/rxjs-rag/actions/runs/49087785182) (16 retrieval suites, 148 native tests, source typecheck). [71-card catalog](https://github.com/hansschenker/rxjs-rku/commit/2f5563d84b76ea7a2d51b4f0eaa2ccd616183b04) synchronized; [navigation/build passed](https://github.com/hansschenker/rxjs-rku/actions/runs/49087859819). Pages deployment blocked: Configure Pages returned Not Found. See [OP-13](OP-13.md). Next OP-14. Complete OP-xx before SO-xx.

- **OP-14 reviewed (2026-12-13):** 76/114 reviewed names; registry 0.16.0. [CI passed](https://github.com/hansschenker/rxjs-rag/actions/runs/49089794589) (17 retrieval suites, 162 native tests, source typecheck). [76-card catalog](https://github.com/hansschenker/rxjs-rku/commit/3aa04d68b116076c4b595acd606e711d7112e6c2) synchronized and exact committed card/index blobs checked; [navigation/build passed](https://github.com/hansschenker/rxjs-rku/actions/runs/49089850823). Pages deployment blocked: Configure Pages returned Not Found. See [OP-14](OP-14.md). Next OP-15. Complete OP-xx before SO-xx.

- **OP-15 reviewed (2026-12-13):** 81/114 reviewed names; registry 0.17.0. [Native CI](https://github.com/hansschenker/rxjs-rag/actions/runs/49090739083) passed: 18/18 retrieval suites, 176/176 native RxJS tests (14 new OP-15 tests), and source TypeScript check. [81 synchronized cards](https://github.com/hansschenker/rxjs-rku/commit/b8bf0a902e020337c0edfd9c322d58e2e4ba1650) pin canonical JSON blob c0c3e77481203af50887049be3d8f334507b6a15; exact deterministic renderer output checked against all 82 committed Markdown blobs. [Catalog navigation/build](https://github.com/hansschenker/rxjs-rku/actions/runs/49090766802) passed; Pages deployment blocked at Configure Pages. See [OP-15](OP-15.md). Next OP-16. Complete OP-xx before SO-xx.

- **OP-16 reviewed (2026-12-13):** 86/114 reviewed names, registry 0.18.0. [Report](OP-16.md). [Native CI](https://github.com/hansschenker/rxjs-rag/actions/runs/49110968565) passed: 19/19 retrieval suites, 191/191 native tests (15 new OP-16 tests), source typecheck. Two characterization tests confirm teardown-triggered subsequent subscription effects with onErrorResumeNextWith and overlapping retryWhen attempts with unsolicited control next. [86 rendered cards](https://github.com/hansschenker/rxjs-rku/commit/8c5d03bd82b4ed24e51cf67305ef1ab62ec53cd8) pin canonical commit a5b041a81f44b7fc632ec0a86329badb16f1ca78, JSON blob e87b51158b9c87fc0130569ad47b6cce8097de96. Deterministic render checked one-to-one and the five new committed cards and catalog index compared exactly; full reread of all 86 committed card files was not completed because of connector call limits. [Catalog navigation/build and artifact upload](https://github.com/hansschenker/rxjs-rku/actions/runs/49110906463) passed; Pages deployment failed at Configure Pages. Prior known sequenceEqual discrepancy retained. 85 verified names, 28 remaining. OP-17 next.

- **OP-17 reviewed (2026-12-13):** 91/114 reviewed names, registry 0.19.0. [Report](OP-17.md). [Initial CI](https://github.com/hansschenker/rxjs-rag/actions/runs/49111529669) passed 20 retrieval suites and source typecheck, with 208/209 runtime tests passing; one shareReplay assertion incorrectly expected a live subscriber to receive only the retained last value. [Corrected CI](https://github.com/hansschenker/rxjs-rag/actions/runs/49111661073) passed: 20/20 retrieval suites, 209/209 native tests (18 new OP-17 tests), source typecheck. The connect early-selector-close activation and dematerialize unknown-string-kind completion characterizations passed. [91 rendered cards](https://github.com/hansschenker/rxjs-rku/commit/12a39bb0424863efa236292d669666bb14d550ec) pin canonical commit a8f060d5f2f2379afd2455623f87f93f06faf635, JSON blob 863dc9ad8174a5513bd95557e3a9a82ede97342a. All 91 cards plus the catalog index were deterministically regenerated from the pinned JSON and committed presentation facets; rebuilding the tree with the 92 generated files returned exactly the original tree dd69c7ef6357cacc63fb892db139fd77e98c2743. [Catalog navigation/build and artifact upload](https://github.com/hansschenker/rxjs-rku/actions/runs/49111607802) passed; Pages deployment failed at Configure Pages. Prior known sequenceEqual discrepancy retained. 90 verified names, 23 remaining. OP-18 next.

- **OP-18 reviewed (2026-12-13):** 96/114 reviewed names, registry 0.20.0. [Report](OP-18.md). [Native CI](https://github.com/hansschenker/rxjs-rag/actions/runs/49114495904) passed on the first run: 21/21 retrieval suites, 223/223 native tests (14 new OP-18 tests), and source TypeScript check. Fixed identity, nullish paths, subscription lifetimes, legacy result-selector arguments, live observation and Promise reuse are verified within the stated scope. [96 synchronized cards](https://github.com/hansschenker/rxjs-rku/commit/f96a562c8ef695ac8c859bb8a024c46493cac64a) pin canonical commit 8b9db015d2276b208d4131001dfb41b687cee0c2, JSON blob 034d0cb51278ce16ca2959d3037e47b626ca6ede. Deterministic regeneration of all 96 cards and catalog index reproduced the exact committed tree 1444149c9ea5fd99df93f924e261f88aa290959f. [Catalog navigation/build and artifact upload](https://github.com/hansschenker/rxjs-rku/actions/runs/49114570583) passed; Pages deployment blocked at Configure Pages. Prior known sequenceEqual discrepancy retained. 95 verified names, 18 remaining. OP-19 next.

- **OP-19 reviewed (2026-12-13):** 101/114 reviewed names, 98 canonical RKUs (three exact aliases resolve to existing canonical records), 100 verified names, 13 remaining. Registry 0.21.0. [OP-19 report](OP-19.md). [Initial CI](https://github.com/hansschenker/rxjs-rag/actions/runs/49115283886) passed 21/22 retrieval suites; the historical six-record projection still contained alias bindings pointing to omitted canonical records. The fixture was corrected to retain aliases whose canonical targets belong to the projection; no behavior vectors changed. [Corrected CI](https://github.com/hansschenker/rxjs-rag/actions/runs/49115320914) passed all 22 retrieval suites, 236/236 native RxJS tests (13 new OP-19 tests), and source TypeScript check. The persistent unsolicited repeatWhen permission overlap and timeout teardown-order characterizations passed. [98 synchronized cards](https://github.com/hansschenker/rxjs-rku/commit/6c8f0dce427858e1d18d1ddcbd443b7101999752) pin canonical commit dedf67d8b571dc9ca16c94e32538bafb46ec390a, JSON blob b2e1d8b569603b2e8a6c8ee3380cc6fe7dcc083d. Deterministic regeneration of all 98 cards and catalog index reproduced exact committed tree a596f5a090fb85e77ee80b14acea383a4509fbb3. [Catalog navigation/build and artifact upload](https://github.com/hansschenker/rxjs-rku/actions/runs/49115398835) passed; deployment remains blocked at Configure Pages. Prior sequenceEqual and timeout diagnostic limitations retained. Next OP-20 (explicit activation and multicasting).

- **OP-20 reviewed (2026-12-13):** 106/114 reviewed names, 103 canonical RKUs, registry 0.22.0. [Report](OP-20.md). [Native CI](https://github.com/hansschenker/rxjs-rag/actions/runs/49116186390) passed 23/23 retrieval suites, 248/248 native RxJS tests (12 new OP-20 tests), and source TypeScript check. The fixed replay selector reuse and pending final value across disconnect/empty reconnect characterizations passed. [103 synchronized cards](https://github.com/hansschenker/rxjs-rku/commit/7cd99cf24c365af30c32d26ea74a805330920d7d) pin [canonical commit](https://github.com/hansschenker/rxjs-rag/commit/6d5ce31fa8c00b5b6cdeabe71a2d2426f8ab48fc), JSON blob d06dae8c979e4c859f28c1716ce663ec7b589e16. The exact committed renderCatalog function independently regenerated all 103 cards and index; the resulting Git tree exactly equals 8545b0470555ade687ca750465d2e0fb5d8cd043. [Catalog navigation and site build](https://github.com/hansschenker/rxjs-rku/actions/runs/49116322818) passed. Pages deployment is skipped on pull requests; the pre-existing Configure Pages blocker is not resolved by this session. Prior sequenceEqual and timeout diagnostic limitations retained. 105 verified names, 8 remaining. OP-21 next.

- **OP-21 source-reviewed (2026-12-13):** 111/114 reviewed names, 108 canonical RKUs, registry 0.23.0; 110 verified names, 3 remaining. [Report](OP-21.md). [Native CI](https://github.com/hansschenker/rxjs-rag/actions/runs/49117049029) passed 24/24 retrieval suites, 261/261 native RxJS tests (13 new OP-21 tests), and source TypeScript check. The zip auxiliary-array mismatch, race list normalization, scheduler admission, capacity and cancellation characterizations passed. [108 synchronized cards](https://github.com/hansschenker/rxjs-rku/commit/f8652a2291bce20e2d6abe54f79bc50f452e8694) pin [canonical commit](https://github.com/hansschenker/rxjs-rag/commit/aee5517a7901b081aa0d4d7166a6558057cb4119), JSON blob 25c393c26e59b1fe6ac8139fc36da9e56f301149. The exact committed renderer independently regenerated 108 cards and catalog index; the resulting Git tree equals 71c02f05349bad2a907aa396ccd29c1d14c5e56f. [Catalog navigation, production build and artifact upload](https://github.com/hansschenker/rxjs-rku/actions/runs/49117124719) passed. Pages deployment failed at Configure Pages; the existing site configuration blocker remains. Prior sequenceEqual and timeout diagnostic limitations retained. OP-22 next.

- **OP-22 source review (2026-12-13)** covered 114 names, 110 canonical RKUs and four aliases. [Final verification](OP-22.md#final-verification-and-delivery) followed the source review.

- **OP-22 final verification (2026-12-13):** [Initial native CI](https://github.com/hansschenker/rxjs-rag/actions/runs/49118586540) exposed the synchronous refCount initial-activation caveat (upstream [1,2,3], downstream [1]); revised characterization preserves it. [Final native CI](https://github.com/hansschenker/rxjs-rag/actions/runs/49118689556) passed 25/25 retrieval suites, 272/272 runtime tests (11 new OP-22 cases), and source TypeScript check. [110 synchronized cards](https://github.com/hansschenker/rxjs-rku/commit/e998c12ca5f7bafef48c781ce0dc7b1e867e5382) pin [canonical commit](https://github.com/hansschenker/rxjs-rag/commit/e77815da4b61260789cc7cf0d3f53fc3a3bd49cd), JSON blob ebc9fcab05a8363115a23a9aec3dfff51e5e79c8. Exact committed renderer independently regenerated 110 cards and catalog index; Git tree b871c3a0c1e7df258db07116e4954ae24b34283c matched. [Catalog navigation, production build and artifact upload](https://github.com/hansschenker/rxjs-rku/actions/runs/49118749962) passed; Pages Configure Pages failed and deploy skipped. 114/114 reviewed names, 110 canonical RKUs, four aliases, 113 verified names under scoped rule (sequenceEqual characterization excluded), 0 remaining. Complete pipeable operator track; source/static track SRC-01–07 remains planned. Prior timeout diagnostic and qualified implementation limitations retained.
