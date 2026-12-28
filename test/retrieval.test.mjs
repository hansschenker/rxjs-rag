import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import { loadKnowledge } from '../src/knowledge.mjs';
import { lookupApi, retrieve, validateKnowledge } from '../src/retrieval.mjs';

function runSuite(kb){
 const passes=[];
 function check(name,condition){if(!condition)throw Error("Failed: "+name);passes.push(name);}
 function rejects(fn){try{fn();return false;}catch{return true;}}
 const report=validateKnowledge(kb);
 check("integrity and six curated records",report.curatedRecords===6);
 check("all six public entry points represented",new Set(kb.apiIndex.entries.map(e=>e.entryPoint)).size===6);
 check("type-only export included",lookupApi(kb,"ObservableInput","rxjs")[0]?.kind==="typeAlias");
 const merge=lookupApi(kb,"merge");
 check("same name different declarations remain distinct",merge.length===2&&merge[0].declarationRef!==merge[1].declarationRef);
 check("scan shares declaration reference across public paths",lookupApi(kb,"scan").length===2&&new Set(lookupApi(kb,"scan").map(e=>e.declarationRef)).size===1);
 for(const [query,operator] of [["process all requests in parallel","mergeMap"],["cancel the previous request when a new one arrives","switchMap"],["process orders one after another","concatMap"],["ignore repeated submissions while saving","exhaustMap"],["keep a running total","scan"],["emit only the final result","reduce"]]){
   const result=retrieve(kb,{query});
   check("lexical candidate ranks first: "+operator,result.candidates[0]?.rku.semanticIdentity.operator===operator);
 }
 const ambiguous=retrieve(kb,{query:"accumulate values"});
 check("generic accumulation remains ambiguous",ambiguous.status==="ambiguous"&&ambiguous.candidates.some(c=>c.rku.id==="operator.scan")&&ambiguous.candidates.some(c=>c.rku.id==="operator.reduce"));
 for(const [policy,operator] of [["allow-overlap","mergeMap"],["only-latest","switchMap"],["queue","concatMap"],["ignore-while-busy","exhaustMap"]]){
   const result=retrieve(kb,{query:"process requests",constraints:{"concurrency.innerPolicy":policy}});
   check("scoped policy match: "+operator,result.status==="constraint-match-within-corpus"&&result.candidates[0]?.rku.semanticIdentity.operator===operator);
 }
 for(const [policy,operator] of [["per-source-next","scan"],["on-source-complete","reduce"]]){
   const r=retrieve(kb,{query:"accumulate values",constraints:{"value.emissionPolicy":policy}});
   check("emission discriminator: "+operator,r.candidateCount===1&&r.candidates[0]?.rku.semanticIdentity.operator===operator);
 }
 check("exact API not falsely claimed as curated",retrieve(kb,{query:"ObservableInput"}).status==="api-only");
 check("qualified API disambiguates",retrieve(kb,{query:"rxjs/operators:merge"}).apiMatches[0]?.entryPoint==="rxjs/operators");
 check("API-only with requirements remains unresolved",retrieve(kb,{query:"map",constraints:{"state.retainsInternalState":false}}).status==="unresolved-api-only");
 check("incompatible requirements",retrieve(kb,{query:"scan",constraints:{"value.emissionPolicy":"on-source-complete"}}).status==="no-compatible-candidate");
 check("unsupported language does not invent matches",retrieve(kb,{query:"unrelated zxq"}).status==="no-match");
 check("limit does not hide ambiguity",retrieve(kb,{query:"accumulate values",limit:1}).status==="ambiguous"&&retrieve(kb,{query:"accumulate values",limit:1}).truncated);
 check("unknown dimension rejected",rejects(()=>retrieve(kb,{query:"scan",constraints:{nonsense:true}})));
 check("invalid constraint value rejected",rejects(()=>retrieve(kb,{query:"scan",constraints:{"sharing.introducesSharing":"false"}})));
 check("invalid limit rejected",rejects(()=>retrieve(kb,{query:"scan",limit:0})));
 check("empty query without constraint rejected",rejects(()=>retrieve(kb,{query:""})));
 const sample=retrieve(kb,{query:"switchMap"});
 check("all three dimensions joined",sample.candidates[0].api.length===2&&sample.candidates[0].topology.edges.some(e=>e.to==="CON.Latest")&&sample.candidates[0].legacyProfile.operator==="switchMap");
 check("deterministic repeated retrieval",JSON.stringify(sample)===JSON.stringify(retrieve(kb,{query:"switchMap"})));
 return passes;
}

test('snapshot and deterministic retrieval checks', () => {
  const kb = loadKnowledge();
  const baseline = new Set(['mergeMap','switchMap','concatMap','exhaustMap','scan','reduce']);
  // The six-record historical projection must retain only edges internal to its induced subgraph.
  const projected = kb.rkus.filter(r => baseline.has(r.semanticIdentity.operator));
  const ids = new Set(projected.map(r => r.id));
  const rkus = projected.map(r => ({ ...r, semanticNeighbors: r.semanticNeighbors.filter(n => ids.has(n.id)), semanticDiscriminators: { ...r.semanticDiscriminators, comparisons: r.semanticDiscriminators.comparisons.filter(c => ids.has(c.neighborId)) } }));
  // Preserve only alias bindings whose canonical targets belong to the historical projection.
  const apiIndex = { ...kb.apiIndex, entries: kb.apiIndex.entries.filter(e => !e.canonicalRkuId || ids.has(e.canonicalRkuId)) };
  const passes = runSuite({ ...kb, rkus, apiIndex });
  if (passes.length < 25) throw Error('Unexpected test count');
});

function runExpandedSuite(kb){
 const passes=[];
 const check=(name,condition)=>{if(!condition)throw Error("Failed: "+name);passes.push(name);};
 const cases=[
  ["map","convert each temperature reading to fahrenheit","project","per-source-next","none-introduced"],
  ["filter","retain only available products","select","per-matching-source-next","none-introduced"],
  ["tap","log every order without changing it","pass-through","per-source-next","configurable-notification-and-lifecycle"],
  ["ignoreElements","ignore all values but retain completion","suppress","no-next","none-introduced"],
  ["finalize","release resources when the subscription ends","pass-through","per-source-next","subscription-teardown"]
 ];
 check("full snapshot validates",validateKnowledge(kb).curatedRecords===kb.rkus.length);
 for(const [op,phrase,action,emission,hook] of cases){
  const exact=retrieve(kb,{query:"rxjs/operators:"+op});
  check(op+" qualified API and RKU",exact.status==="candidate"&&exact.candidates[0]?.rku.id==="operator."+op&&exact.candidates[0].api.length===2);
  check(op+" discovery",retrieve(kb,{query:phrase}).candidates.some(c=>c.rku.id==="operator."+op));
  const req={query:op,constraints:{"value.action":action,"value.emissionPolicy":emission,"observation.hookPolicy":hook}};
  check(op+" compatible constraints",retrieve(kb,req).status==="constraint-match-within-corpus");
  check(op+" incompatible constraints",retrieve(kb,{query:op,constraints:{"concurrency.innerPolicy":"only-latest"}}).status==="no-compatible-candidate");
  check(op+" graph evidence",exact.candidates[0].topology.edges.some(e=>e.relation==="realizes"&&e.to===exact.candidates[0].rku.semanticIdentity.strategyId));
  check(op+" pinned function binding",exact.candidates[0].api.every(e=>e.kind==="function"));
  check(op+" scope and test evidence",exact.candidates[0].rku.validationStatus!=="draft"&&exact.candidates[0].rku.evidence.upstreamTest.ref==="7.8.2");
 }
 const acc=retrieve(kb,{query:"accumulate values",constraints:{"value.action":"accumulate","value.emissionPolicy":"per-source-next"}});
 check("accumulation discriminator within reviewed corpus",acc.candidates.some(c=>c.rku.id==="operator.scan")&&!acc.candidates.some(c=>c.rku.id==="operator.map"));
 const broad=retrieve(kb,{query:"accumulate values",constraints:{"value.emissionPolicy":"per-source-next"},limit:1});
 check("broad constraint remains ambiguous despite limit",broad.status==="ambiguous"&&broad.truncated);
 const pass=retrieve(kb,{query:"pass through",constraints:{"value.action":"pass-through"},limit:1});
 check("pass-through requires further discrimination",pass.status==="ambiguous"&&pass.truncated);
 const cleanup=retrieve(kb,{query:"observe lifecycle",constraints:{"value.action":"pass-through","observation.hookPolicy":"subscription-teardown"}});
 check("teardown action discoverable",cleanup.candidates.some(c=>c.rku.id==="operator.finalize")&&!cleanup.candidates.some(c=>c.rku.id==="operator.tap"));
 const f=retrieve(kb,{query:"finalize"}).candidates[0];
 if(!kb.profiles.some(p=>p.operator==="finalize")){
  check("missing fingerprint explicitly retained",f.legacyProfile===null&&f.rku.evidence.profileStatus==="missing-in-snapshot");
  const bad=JSON.parse(JSON.stringify(kb));
  delete bad.rkus.find(r=>r.id==="operator.finalize").evidence.profileStatus;
  let rejected=false;try{validateKnowledge(bad)}catch{rejected=true}
  check("unacknowledged missing fingerprint rejected",rejected);
 }
 check("index is internal state",["map","filter"].every(op=>retrieve(kb,{query:op}).candidates[0].rku.semanticVector.values["state.retainsInternalState"]===true));
 return passes;
}

test('OP-01 retrieval and expanded registry', () => { runExpandedSuite(loadKnowledge()); });

function runOP02Suite(kb){
 const check=(name,condition)=>{if(!condition)throw Error("OP-02: "+name);};
 const cases=[
 ["take","stop after a specified number of readings","prefix-count","source-or-prefix-count","per-source-next"],
 ["takeLast","collect the final readings","suffix-count","source-completion","on-source-complete"],
 ["takeUntil","end collection when stop is clicked","notifier-next","source-or-notifier-next","per-source-next"],
 ["takeWhile","continue while readings are safe","continuation-predicate","source-or-predicate-failure","per-matching-source-next"],
 ["first","find the first matching record","first-eligible","first-eligible-or-source-empty-error","first-eligible-next"]
 ];
 check("knowledge integrity",validateKnowledge(kb).curatedRecords===kb.rkus.length);
 for(const [op,phrase,control,completion,emission] of cases){
  const exact=retrieve(kb,{query:"rxjs/operators:"+op});
  check(op+" exact",exact.status==="candidate"&&exact.candidates[0].rku.id==="operator."+op);
  check(op+" discovery",retrieve(kb,{query:phrase}).candidates.some(c=>c.rku.id==="operator."+op));
  const constraints={"boundary.control":control,"termination.completionPolicy":completion,"value.emissionPolicy":emission};
  const selected=retrieve(kb,{query:"",constraints});
  check(op+" scoped discriminator",selected.status==="constraint-match-within-corpus"&&selected.candidates[0].rku.id==="operator."+op);
  check(op+" conflicting constraint",retrieve(kb,{query:op,constraints:{"concurrency.innerPolicy":"only-latest"}}).status==="no-compatible-candidate");
  check(op+" pinned function bindings",exact.candidates[0].api.length===2&&exact.candidates[0].api.every(a=>a.kind==="function"));
  check(op+" graph and provenance",exact.candidates[0].topology.edges.some(e=>e.relation==="realizes"&&e.to===exact.candidates[0].rku.semanticIdentity.strategyId)&&exact.candidates[0].rku.evidence.upstreamTest.ref==="7.8.2");
 }
 const broad=retrieve(kb,{query:"select",constraints:{"value.action":"select"},limit:1});
 check("broad selection remains ambiguous",broad.status==="ambiguous"&&broad.truncated);
 check("first absence distinct from take",retrieve(kb,{query:"first",constraints:{"termination.errorPolicy":"propagate-and-teardown"}}).status==="no-compatible-candidate");
 check("takeUntil distinct from time duration",retrieve(kb,{query:"takeUntil",constraints:{"time.introducesScheduling":false}}).status==="constraint-match-within-corpus");
 check("previous records not falsely classified",retrieve(kb,{query:"map",constraints:{"boundary.control":"prefix-count"}}).status==="no-compatible-candidate");
}
test('OP-02 boundary selection and lifetime retrieval',()=>runOP02Suite(loadKnowledge()));

function runOP03Suite(kb){
 const check=(name,condition)=>{if(!condition)throw Error("OP-03: "+name);};
 const cases=[
 ["skip","ignore initial warmup readings","skip-prefix-count","source-completion","per-source-next-after-opening","take"],
 ["skipLast","exclude trailing records","skip-suffix-count","source-completion","per-source-next-after-count-lag","takeLast"],
 ["skipUntil","start forwarding when ready signal arrives","notifier-open","source-completion","per-source-next-after-opening","takeUntil"],
 ["skipWhile","ignore readings until first safe reading","predicate-open","source-completion","per-source-next-after-opening","takeWhile"],
 ["elementAt","return the third reading","positional-index","position-or-source-range-error","positional-next","first"]
 ];
 check("knowledge integrity",validateKnowledge(kb).curatedRecords===kb.rkus.length);
 for(const [op,phrase,control,completion,emission,dual] of cases){
  const exact=retrieve(kb,{query:"rxjs/operators:"+op});
  check(op+" exact",exact.status==="candidate"&&exact.candidates[0].rku.id==="operator."+op);
  check(op+" discovery",retrieve(kb,{query:phrase}).candidates.some(c=>c.rku.id==="operator."+op));
  const selected=retrieve(kb,{query:"",constraints:{"boundary.control":control,"termination.completionPolicy":completion,"value.emissionPolicy":emission}});
  check(op+" scoped discriminator",selected.status==="constraint-match-within-corpus"&&selected.candidates[0].rku.id==="operator."+op);
  check(op+" conflicting dual constraint",retrieve(kb,{query:dual,constraints:{"boundary.control":control}}).status==="no-compatible-candidate");
  check(op+" pinned API functions",exact.candidates[0].api.length===2&&exact.candidates[0].api.every(a=>a.kind==="function"));
  check(op+" graph and provenance",exact.candidates[0].topology.edges.some(e=>e.relation==="realizes"&&e.to===exact.candidates[0].rku.semanticIdentity.strategyId)&&exact.candidates[0].rku.evidence.upstreamTest.ref==="7.8.2");
  check(op+" bidirectional neighbor",exact.candidates[0].rku.semanticNeighbors.some(n=>n.id==="operator."+dual)&&retrieve(kb,{query:dual}).candidates[0].rku.semanticNeighbors.some(n=>n.id==="operator."+op));
 }
 const broad=retrieve(kb,{query:"",constraints:{"value.emissionPolicy":"per-source-next-after-opening"},limit:1});
 check("opening gate remains ambiguous",broad.status==="ambiguous"&&broad.candidateCount===3&&broad.truncated);
 check("suffix lag is not scheduling",retrieve(kb,{query:"skipLast",constraints:{"time.introducesScheduling":true}}).status==="no-compatible-candidate");
 check("positional absence differs from first",retrieve(kb,{query:"elementAt",constraints:{"termination.errorPolicy":"propagate-or-empty-error"}}).status==="no-compatible-candidate");
 check("opening gate does not close on notifier next",retrieve(kb,{query:"skipUntil",constraints:{"termination.completionPolicy":"source-or-notifier-next"}}).status==="no-compatible-candidate");
}
test('OP-03 skipping and positional selection retrieval',()=>runOP03Suite(loadKnowledge()));

function runOP04Suite(kb){
 const check=(name,condition)=>{if(!condition)throw Error("OP-04: "+name);};
 const cases=[
 ["distinct","ignore all previously encountered identifiers","seen-key-set","historical-membership","per-novel-key-next"],
 ["distinctUntilChanged","compare to the last emitted key","last-emitted-key","last-emitted-key-comparison","first-or-unsuppressed-next"],
 ["distinctUntilKeyChanged","ignore repeated status properties","last-emitted-value-property","last-emitted-property-comparison","first-or-unsuppressed-next"],
 ["pairwise","combine previous and current values","previous-input","none-pair-construction","per-source-next-after-first"],
 ["sequenceEqual","compare expected and actual event traces","unmatched-pair-queues","ordered-sequence-comparison","on-sequence-decision"]
 ];
 check("knowledge integrity",validateKnowledge(kb).curatedRecords===kb.rkus.length);
 for(const [op,phrase,memory,comparison,emission] of cases){
  const exact=retrieve(kb,{query:"rxjs/operators:"+op});
  check(op+" exact",exact.status==="candidate"&&exact.candidates[0].rku.id==="operator."+op);
  check(op+" discovery",retrieve(kb,{query:phrase}).candidates.some(c=>c.rku.id==="operator."+op));
  const selected=retrieve(kb,{query:"",constraints:{"state.memoryPolicy":memory,"comparison.policy":comparison,"value.emissionPolicy":emission}});
  check(op+" scoped discriminator",selected.status==="constraint-match-within-corpus"&&selected.candidates[0].rku.id==="operator."+op);
  check(op+" incompatible policy",retrieve(kb,{query:op,constraints:{"time.introducesScheduling":true}}).status==="no-compatible-candidate");
  check(op+" pinned API functions",exact.candidates[0].api.length===2&&exact.candidates[0].api.every(a=>a.kind==="function"));
  check(op+" graph and provenance",exact.candidates[0].topology.edges.some(e=>e.relation==="realizes"&&e.to===exact.candidates[0].rku.semanticIdentity.strategyId)&&exact.candidates[0].rku.evidence.upstreamTest.ref==="7.8.2");
 }
 const broad=retrieve(kb,{query:"",constraints:{"value.emissionPolicy":"first-or-unsuppressed-next"},limit:1});
 check("change detection remains ambiguous",broad.status==="ambiguous"&&broad.candidateCount===2&&broad.truncated);
 check("historical vs last emitted incompatible",retrieve(kb,{query:"distinct",constraints:{"state.memoryPolicy":"last-emitted-key"}}).status==="no-compatible-candidate");
 check("adjacency uses input not emitted reference",retrieve(kb,{query:"pairwise",constraints:{"state.memoryPolicy":"last-emitted-value-property"}}).status==="no-compatible-candidate");
 const s=retrieve(kb,{query:"sequenceEqual"}).candidates[0];
 check("two data inputs",s.rku.semanticIdentity.externalTopology==="2 → 1");
 check("known length discrepancy queryable",retrieve(kb,{query:"",constraints:{"comparison.lengthAgreement":"known-false-positive"}}).candidates[0]?.rku.id==="operator.sequenceEqual");
 check("length discrepancy explicit in selection exclusion",s.rku.semanticDiscriminators.exclusionRule.includes("correct length-sensitive equality"));
 if(!kb.profiles.some(p=>p.operator==="sequenceEqual")){
  check("missing legacy profile explicit",s.legacyProfile===null&&s.rku.evidence.profileStatus==="missing-in-snapshot");
  const bad=JSON.parse(JSON.stringify(kb));delete bad.rkus.find(r=>r.id==="operator.sequenceEqual").evidence.profileStatus;
  let rejected=false;try{validateKnowledge(bad)}catch{rejected=true}check("unacknowledged missing profile rejected",rejected);
 }
 check("earlier record not falsely classified",retrieve(kb,{query:"scan",constraints:{"state.memoryPolicy":"seen-key-set"}}).status==="no-compatible-candidate");
}
test('OP-04 memory, equality and adjacency retrieval',()=>runOP04Suite(loadKnowledge()));

test('OP-05 search and terminal selection retrieval',()=>{
 const kb=loadKnowledge();
 const check=(name,condition)=>{if(!condition)throw Error("OP-05: "+name);};
 check("integrity",validateKnowledge(kb).curatedRecords===kb.rkus.length);
 const cases=[["find","find the first matching value","first-match-or-completion","eligible-value","undefined-sentinel","stop-after-first"],["findIndex","find the position of the first match","first-match-or-completion","zero-based-index","minus-one-sentinel","stop-after-first"],["last","select the last eligible value","completion-only","eligible-value","empty-error","retain-latest"],["single","require exactly one eligible value","second-match-or-completion","eligible-value","empty-or-not-found-error","error-on-second"],["isEmpty","determine whether a sequence is empty","first-next-or-completion","boolean","true-on-empty","stop-on-any"]];
 for(const [op,phrase,decision,shape,absence,excess] of cases){
  const exact=retrieve(kb,{query:"rxjs/operators:"+op});
  check(op+" exact",exact.status==="candidate"&&exact.candidates[0].rku.id==="operator."+op);
  check(op+" discovery",retrieve(kb,{query:phrase}).candidates.some(c=>c.rku.id==="operator."+op));
  const match=retrieve(kb,{query:"",constraints:{"selection.decisionPolicy":decision,"selection.resultShape":shape,"selection.absencePolicy":absence,"selection.excessPolicy":excess}});
  check(op+" scoped discriminator",match.status==="constraint-match-within-corpus"&&match.candidates[0].rku.id==="operator."+op);
  check(op+" two function bindings",exact.candidates[0].api.length===2&&exact.candidates[0].api.every(a=>a.kind==="function"));
  check(op+" pinned evidence",exact.candidates[0].rku.evidence.upstreamTest.ref==="7.8.2"&&exact.candidates[0].topology.edges.some(e=>e.relation==="realizes"&&e.to===exact.candidates[0].rku.semanticIdentity.strategyId));
  check(op+" no scheduling",retrieve(kb,{query:op,constraints:{"time.introducesScheduling":true}}).status==="no-compatible-candidate");
 }
 const broad=retrieve(kb,{query:"",constraints:{"selection.decisionPolicy":"first-match-or-completion"},limit:1});
 check("first match alone ambiguous",broad.status==="ambiguous"&&broad.candidateCount===3&&broad.truncated);
 check("first and find absence differ",retrieve(kb,{query:"first",constraints:{"selection.absencePolicy":"undefined-sentinel"}}).status==="no-compatible-candidate");
 check("last does not assert uniqueness",retrieve(kb,{query:"last",constraints:{"selection.excessPolicy":"error-on-second"}}).status==="no-compatible-candidate");
 check("older record not falsely classified",retrieve(kb,{query:"scan",constraints:{"selection.resultShape":"boolean"}}).status==="no-compatible-candidate");
});

test('OP-06 terminal aggregation and predicate retrieval',()=>{
 const kb=loadKnowledge();
 const check=(name,condition)=>{if(!condition)throw Error("OP-06: "+name);};
 check("integrity",validateKnowledge(kb).curatedRecords===kb.rkus.length);
 const cases=[["count","count all source values","count-eligible","zero-seed","emit-zero","numeric-count","completion-only"],["min","determine the minimum value","minimum","first-input","complete-without-next","original-value","completion-only"],["max","determine the maximum value","maximum","first-input","complete-without-next","original-value","completion-only"],["every","check whether every value satisfies a predicate","universal-predicate","no-result-accumulator","emit-true","boolean","first-counterexample-or-completion"],["toArray","collect all values into one array","collect-all","fresh-empty-array","emit-empty-array","array","completion-only"]];
 for(const [op,phrase,operation,init,empty,shape,release] of cases){
  const exact=retrieve(kb,{query:"rxjs/operators:"+op});
  check(op+" exact",exact.status==="candidate"&&exact.candidates[0].rku.id==="operator."+op);
  check(op+" lexical discovery",retrieve(kb,{query:phrase}).candidates.some(c=>c.rku.id==="operator."+op));
  const match=retrieve(kb,{query:"",constraints:{"aggregation.operation":operation,"aggregation.initialization":init,"aggregation.emptyOutcome":empty,"aggregation.resultShape":shape,"aggregation.releasePolicy":release}});
  check(op+" scoped discriminator",match.status==="constraint-match-within-corpus"&&match.candidates[0].rku.id==="operator."+op);
  check(op+" two function bindings",exact.candidates[0].api.length===2&&exact.candidates[0].api.every(a=>a.kind==="function"));
  check(op+" pinned evidence",exact.candidates[0].rku.evidence.upstreamTest.ref==="7.8.2"&&exact.candidates[0].topology.edges.some(e=>e.relation==="realizes"&&e.to===exact.candidates[0].rku.semanticIdentity.strategyId));
  check(op+" no implicit sharing",retrieve(kb,{query:op,constraints:{"sharing.introducesSharing":true}}).status==="no-compatible-candidate");
 }
 const broad=retrieve(kb,{query:"",constraints:{"aggregation.releasePolicy":"completion-only"},limit:1});
 check("terminal release alone ambiguous",broad.status==="ambiguous"&&broad.truncated);
 for(const [op,release] of [["scan","per-source-next"],["reduce","completion-only"]]){
  const r=retrieve(kb,{query:"",constraints:{"aggregation.operation":"general-fold","aggregation.releasePolicy":release}});
  check(op+" generic fold release",r.status==="constraint-match-within-corpus"&&r.candidates[0].rku.id==="operator."+op);
 }
 const extrema=retrieve(kb,{query:"",constraints:{"aggregation.resultShape":"original-value","comparison.tiePolicy":"prefer-incoming-on-tie"}});
 check("extrema need ordering direction",extrema.status==="ambiguous"&&extrema.candidates.some(c=>c.rku.id==="operator.min")&&extrema.candidates.some(c=>c.rku.id==="operator.max"));
 check("empty count differs from extrema",retrieve(kb,{query:"min",constraints:{"aggregation.emptyOutcome":"emit-zero"}}).status==="no-compatible-candidate");
 check("every false early is not existence",retrieve(kb,{query:"isEmpty",constraints:{"aggregation.releasePolicy":"first-counterexample-or-completion"}}).status==="no-compatible-candidate");
 check("array collection canonical boundary family",retrieve(kb,{query:"toArray"}).candidates[0].rku.semanticIdentity.strategyId==="BND.Completion");
 check("older record not falsely classified",retrieve(kb,{query:"map",constraints:{"aggregation.operation":"general-fold"}}).status==="no-compatible-candidate");
});

test('RCM completion profile retrieval and scope',()=>{
 const kb=loadKnowledge();
 const check=(name,condition)=>{if(!condition)throw Error("RCM: "+name);};
 const fields=["completion.origin","completion.condition","completion.action","completion.knowledge"];
 check("registry integrity",validateKnowledge(kb).curatedRecords===kb.rkus.length);
 check("all four dimensions registered",fields.every(k=>kb.registry.dimensions[k]));
 for(const r of kb.rkus){
  const v=r.semanticVector.values;
  check(r.id+" complete profile",fields.every(k=>typeof v[k]==="string"&&kb.registry.dimensions[k].values.includes(v[k])));
 }
 // Baseline through OP-06: all 36 must be deliberately classified. Future records
 // may use not-classified with an explicit scope until reviewed.
 const reviewed=["mergeMap","switchMap","concatMap","exhaustMap","scan","reduce","map","filter","tap","ignoreElements","finalize","take","takeLast","takeUntil","takeWhile","first","skip","skipLast","skipUntil","skipWhile","elementAt","distinct","distinctUntilChanged","distinctUntilKeyChanged","pairwise","sequenceEqual","find","findIndex","last","single","isEmpty","count","min","max","every","toArray"];
 for(const n of reviewed){
  const r=kb.rkus.find(x=>x.id==="operator."+n);
  check(n+" explicit profile",r&&fields.every(k=>!["not-classified","notApplicable"].includes(r.semanticVector.values[k])));
 }
 for(const [name,origin,condition,action,knowledge] of [["mergeMap","outer-and-inner","inner-completion-or-outer-completion-with-drain-check","release-capacity-and-check-drain","work-finished-or-outer-ended"],["switchMap","outer-and-inner","inner-completion-or-outer-completion-with-drain-check","clear-active-inner-and-check-drain","work-finished-or-outer-ended"],["concatMap","outer-and-inner","inner-completion-or-outer-completion-with-drain-check","advance-queue-and-check-drain","work-finished-or-outer-ended"],["exhaustMap","outer-and-inner","inner-completion-or-outer-completion-with-drain-check","reopen-admission-and-check-drain","work-finished-or-outer-ended"],["scan","data-source","source-completes","propagate","end-of-input"],["reduce","data-source","source-completes","emit-final-if-present-and-complete","final-aggregate"],["map","data-source","source-completes","propagate","end-of-input"],["filter","data-source","source-completes","propagate","end-of-input"],["tap","data-source","source-completes","observe-and-propagate","end-of-input"],["ignoreElements","data-source","source-completes","propagate","end-of-input"],["finalize","data-source","source-completes","propagate-and-teardown-cleanup","end-of-input"],["take","data-source","source-completes","propagate","end-of-input"],["takeLast","data-source","source-completes","emit-retained-suffix-and-complete","final-suffix"],["takeUntil","data-and-control","data-completes-control-completion-ignored","propagate-and-release-control","data-ended-not-control-trigger"],["takeWhile","data-source","source-completes","propagate","end-of-input"],["first","data-source","source-completes-without-required-result","error-on-absence","absence-of-match"],["skip","data-source","source-completes","propagate","end-of-input"],["skipLast","data-source","source-completes","discard-retained-suffix-and-complete","excluded-suffix"],["skipUntil","data-and-control","data-completes-control-completion-ignored","propagate-and-release-control","data-ended-not-control-trigger"],["skipWhile","data-source","source-completes","propagate","end-of-input"],["elementAt","data-source","source-completes-without-required-result","error-on-absence","absence-of-position"],["distinct","data-source","source-completes","propagate","end-of-input"],["distinctUntilChanged","data-source","source-completes","propagate","end-of-input"],["distinctUntilKeyChanged","data-source","source-completes","propagate","end-of-input"],["pairwise","data-source","source-completes","propagate","end-of-input"],["sequenceEqual","multiple-data-sources","input-completion-and-peer-state","mark-completed-and-evaluate-when-both-complete","sequence-comparison-evidence"],["find","data-source","source-completes-without-required-result","emit-undefined-and-complete","absence-of-match"],["findIndex","data-source","source-completes-without-required-result","emit-minus-one-and-complete","absence-of-match"],["last","data-source","source-completes","emit-last-or-error","final-match-or-absence"],["single","data-source","source-completes","emit-unique-or-error","uniqueness-or-absence"],["isEmpty","data-source","source-completes-without-next","emit-true-and-complete","empty-sequence"],["count","data-source","source-completes","emit-final-and-complete","final-aggregate"],["min","data-source","source-completes","emit-final-if-present-and-complete","final-aggregate"],["max","data-source","source-completes","emit-final-if-present-and-complete","final-aggregate"],["every","data-source","source-completes-without-counterexample","emit-true-and-complete","no-counterexample"],["toArray","data-source","source-completes","emit-final-and-complete","final-aggregate"]]){
  const r=retrieve(kb,{query:name,constraints:Object.fromEntries(fields.map((k,i)=>[k,[origin,condition,action,knowledge][i]]))});
  check(name+" exact classification",r.status==="constraint-match-within-corpus"&&r.candidates[0].rku.id==="operator."+name);
 }
 const aggregate=retrieve(kb,{query:"",constraints:{"completion.knowledge":"final-aggregate"}});
 check("finality remains ambiguous",aggregate.status==="ambiguous"&&["reduce","count","min","max","toArray"].every(n=>aggregate.candidates.some(c=>c.rku.id==="operator."+n)));
 check("scan does not release a final aggregate",retrieve(kb,{query:"scan",constraints:{"completion.knowledge":"final-aggregate"}}).status==="no-compatible-candidate");
 const queue=retrieve(kb,{query:"",constraints:{"completion.origin":"outer-and-inner","completion.action":"advance-queue-and-check-drain"}});
 check("queue progression",queue.candidates.some(c=>c.rku.id==="operator.concatMap"));
 check("control complete not next",retrieve(kb,{query:"takeUntil",constraints:{"completion.condition":"data-completes-control-completion-ignored"}}).status==="constraint-match-within-corpus");
 check("sequenceEqual limitation remains",retrieve(kb,{query:"sequenceEqual",constraints:{"completion.knowledge":"sequence-comparison-evidence","comparison.lengthAgreement":"known-false-positive"}}).status==="constraint-match-within-corpus");
 check("finalize not completion-only",retrieve(kb,{query:"finalize",constraints:{"completion.action":"propagate-and-teardown-cleanup"}}).status==="constraint-match-within-corpus");
});

test('OP-07 boundary introduction, completion and deadline retrieval',()=>{
 const kb=loadKnowledge(),check=(n,c)=>{if(!c)throw Error("OP-07: "+n)};
 check("integrity",validateKnowledge(kb).curatedRecords===kb.rkus.length);
 const cases=[["defaultIfEmpty","supply a default on empty completion","default-on-empty-completion","data-source","source-completes-without-next","emit-default-if-empty-and-complete","empty-sequence-or-end-of-input"],["throwIfEmpty","require a nonempty sequence","reject-empty-completion","data-source","source-completes-without-next","error-if-empty-otherwise-propagate","empty-sequence-or-end-of-input"],["startWith","prepend configured values","prepend-on-subscription","data-and-introduced-sequence","prefix-completes-then-source-completes","connect-source-then-propagate","prefix-drained-or-data-ended"],["endWith","append configured values after normal completion","append-on-normal-completion","data-and-introduced-sequence","source-completes-then-suffix-completes","connect-suffix-then-complete","data-ended-or-suffix-drained"],["timeout","enforce a temporal deadline","none-in-default-scope","data-source","source-completes","cancel-deadline-and-propagate","source-ended-before-deadline"]];
 for(const [op,phrase,intro,origin,condition,action,knowledge] of cases){
  const exact=retrieve(kb,{query:"rxjs/operators:"+op});
  check(op+" exact",exact.status==="candidate"&&exact.candidates[0].rku.id==="operator."+op);
  check(op+" discovery",retrieve(kb,{query:phrase}).candidates.some(c=>c.rku.id==="operator."+op));
  const scoped=retrieve(kb,{query:"",constraints:{"boundary.introductionPolicy":intro,"completion.origin":origin,"completion.condition":condition,"completion.action":action,"completion.knowledge":knowledge}});
  check(op+" scoped",scoped.status==="constraint-match-within-corpus"&&scoped.candidates[0].rku.id==="operator."+op);
  check(op+" function bindings",exact.candidates[0].api.length===2&&exact.candidates[0].api.every(a=>a.kind==="function"));
  check(op+" pinned evidence",exact.candidates[0].rku.evidence.upstreamTest.ref==="7.8.2"&&exact.candidates[0].topology.edges.some(e=>e.relation==="realizes"&&e.to===exact.candidates[0].rku.semanticIdentity.strategyId));
 }
 const empty=retrieve(kb,{query:"",constraints:{"completion.condition":"source-completes-without-next"}});
 check("empty completion alone ambiguous",empty.status==="ambiguous"&&["defaultIfEmpty","throwIfEmpty","isEmpty"].every(n=>empty.candidates.some(c=>c.rku.id==="operator."+n)));
 check("timeout unlike empty completion",retrieve(kb,{query:"timeout",constraints:{"completion.condition":"source-completes-without-next"}}).status==="no-compatible-candidate");
 check("deadline default",retrieve(kb,{query:"",constraints:{"time.deadlinePolicy":"first-and-inter-next-relative","time.deadlineOutcome":"error"}}).candidates[0]?.rku.id==="operator.timeout");
 check("diagnostic discrepancy queryable",retrieve(kb,{query:"timeout",constraints:{"diagnostics.timeoutLastValue":"cleared-before-report"}}).status==="constraint-match-within-corpus");
 for(const n of ["endWith","throwIfEmpty"]){const c=retrieve(kb,{query:n}).candidates[0];check(n+" missing fingerprint",c.legacyProfile===null&&c.rku.evidence.profileStatus==="missing-in-snapshot");}
 check("previous sequenceEqual limitation retained",retrieve(kb,{query:"sequenceEqual",constraints:{"comparison.lengthAgreement":"known-false-positive"}}).status==="constraint-match-within-corpus");
});

test('OP-08 higher-order input form, activation and readiness retrieval',()=>{
 const kb=loadKnowledge(),check=(n,c)=>{if(!c)throw Error("OP-08: "+n)};
 check("integrity",validateKnowledge(kb).curatedRecords===kb.rkus.length);
 for(const [op,phrase,policy,activation,pending,readiness] of [["mergeAll","flatten inner inputs with overlap","allow-overlap","on-arrival-default-unbounded","no-queue-default-unbounded","per-inner-next-no-global-barrier"],["switchAll","flatten only the latest inner input","only-latest","replace-active-on-arrival","supersede-no-queue","per-inner-next-no-global-barrier"],["concatAll","flatten inner inputs sequentially","queue","when-capacity-available","fifo-inner-inputs","per-inner-next-no-global-barrier"],["exhaustAll","ignore inner inputs while busy","ignore-while-busy","on-arrival-when-idle","discard-busy","per-inner-next-no-global-barrier"],["combineLatestAll","collect inner inputs then combine their latest values","notApplicable","after-outer-completion","collect-until-outer-completion","all-inners-have-first-value"]]){
  const exact=retrieve(kb,{query:"rxjs/operators:"+op});
  check(op+" exact",exact.status==="candidate"&&exact.candidates[0].rku.id==="operator."+op);
  check(op+" discovery",retrieve(kb,{query:phrase}).candidates.some(c=>c.rku.id==="operator."+op));
  const scoped=retrieve(kb,{query:"",constraints:{"higherOrder.inputForm":"already-described-inputs","concurrency.innerPolicy":policy,"higherOrder.activationPolicy":activation,"higherOrder.pendingPolicy":pending,"coordination.readinessPolicy":readiness}});
  check(op+" scoped",scoped.status==="constraint-match-within-corpus"&&scoped.candidates[0].rku.id==="operator."+op);
  check(op+" function bindings",exact.candidates[0].api.length===2&&exact.candidates[0].api.every(a=>a.kind==="function"));
  check(op+" pinned evidence",exact.candidates[0].rku.evidence.upstreamTest.ref==="7.8.2"&&exact.candidates[0].topology.edges.some(e=>e.relation==="realizes"&&e.to===exact.candidates[0].rku.semanticIdentity.strategyId));
  check(op+" complete profile",["origin","condition","action","knowledge"].every(k=>!["not-classified","notApplicable"].includes(exact.candidates[0].rku.semanticVector.values["completion."+k])));
 }
 for(const [policy,all,map] of [["allow-overlap","mergeAll","mergeMap"],["only-latest","switchAll","switchMap"],["queue","concatAll","concatMap"],["ignore-while-busy","exhaustAll","exhaustMap"]]){
  const both=retrieve(kb,{query:"",constraints:{"concurrency.innerPolicy":policy}});
  check(policy+" remains ambiguous",both.status==="ambiguous"&&both.candidates.some(c=>c.rku.id==="operator."+all)&&both.candidates.some(c=>c.rku.id==="operator."+map));
  for(const [form,n] of [["already-described-inputs",all],["outer-values-with-project",map]]){
   const r=retrieve(kb,{query:"",constraints:{"concurrency.innerPolicy":policy,"higherOrder.inputForm":form,"feedback.policy":"none"}});
   check(n+" input form",r.status==="constraint-match-within-corpus"&&r.candidates[0].rku.id==="operator."+n);
  }
 }
 check("queue holds different objects",retrieve(kb,{query:"concatMap",constraints:{"higherOrder.pendingPolicy":"fifo-inner-inputs"}}).status==="no-compatible-candidate");
 check("outer completion activates coordination",retrieve(kb,{query:"",constraints:{"completion.action":"connect-collected-inputs-and-check-all-complete","coordination.readinessPolicy":"all-inners-have-first-value"}}).candidates[0]?.rku.id==="operator.combineLatestAll");
 check("mergeAll not readiness barrier",retrieve(kb,{query:"mergeAll",constraints:{"coordination.readinessPolicy":"all-inners-have-first-value"}}).status==="no-compatible-candidate");
});

test('OP-09 trigger ownership, readiness, retention and subscription retrieval',()=>{
 const kb=loadKnowledge(),check=(n,c)=>{if(!c)throw Error("OP-09: "+n)};
 check("integrity",validateKnowledge(kb).curatedRecords===kb.rkus.length);
 for(const [op,phrase,trigger,ready,retention,subscription,termination] of [["combineLatestWith","combine latest values from all inputs","any-input-next-after-readiness","all-inputs-have-first-value","latest-per-input","source-first-overlap-allowed","all-inputs-complete"],["withLatestFrom","sample auxiliary latest values on a primary trigger","primary-next-after-readiness","all-auxiliaries-have-first-value","latest-per-auxiliary","auxiliaries-first-then-primary","primary-source-completion"],["zipWith","pair input values by position","next-completes-positional-tuple","all-input-queues-nonempty","fifo-per-input","source-first-overlap-allowed","completed-input-queue-exhausted"],["mergeWith","forward values from concurrently connected inputs","any-connected-input-next","no-global-barrier","no-payload-buffer","source-first-overlap-allowed","all-inputs-complete"],["concatWith","connect fixed inputs in sequence","active-input-next","no-global-barrier","no-payload-buffer","source-first-sequential","all-sequential-inputs-drained"]]){
  const exact=retrieve(kb,{query:"rxjs/operators:"+op});
  check(op+" exact",exact.status==="candidate"&&exact.candidates[0].rku.id==="operator."+op);
  check(op+" discovery",retrieve(kb,{query:phrase}).candidates.some(c=>c.rku.id==="operator."+op));
  const scoped=retrieve(kb,{query:"",constraints:{"coordination.apiParameterization":"with-variadic","coordination.inputSetPolicy":"fixed-source-plus-arguments","coordination.triggerPolicy":trigger,"coordination.readinessPolicy":ready,"coordination.valueRetention":retention,"coordination.subscriptionPolicy":subscription,"termination.completionPolicy":termination}});
  check(op+" scoped",scoped.status==="constraint-match-within-corpus"&&scoped.candidates[0].rku.id==="operator."+op);
  check(op+" pinned API and evidence",exact.candidates[0].api.length===2&&exact.candidates[0].api.every(a=>a.kind==="function")&&exact.candidates[0].rku.evidence.upstreamTest.ref==="7.8.2");
  check(op+" graph and completion",exact.candidates[0].topology.edges.some(e=>e.relation==="realizes"&&e.to===exact.candidates[0].rku.semanticIdentity.strategyId)&&["origin","condition","action","knowledge"].every(k=>!["not-classified","notApplicable"].includes(exact.candidates[0].rku.semanticVector.values["completion."+k])));
 }
 const latest=retrieve(kb,{query:"",constraints:{"coordination.triggerPolicy":"any-input-next-after-readiness","coordination.valueRetention":"latest-per-input"}});
 check("fixed and collected latest remain ambiguous",latest.status==="ambiguous"&&latest.candidates.some(c=>c.rku.id==="operator.combineLatestWith")&&latest.candidates.some(c=>c.rku.id==="operator.combineLatestAll"));
 check("source-only trigger excludes symmetric latest",retrieve(kb,{query:"combineLatestWith",constraints:{"coordination.triggerPolicy":"primary-next-after-readiness"}}).status==="no-compatible-candidate");
 check("zip completion exhaustion",retrieve(kb,{query:"",constraints:{"completion.knowledge":"no-further-complete-tuple-when-exhausted","coordination.valueRetention":"fifo-per-input","coordination.inputSetPolicy":"fixed-source-plus-arguments","coordination.apiParameterization":"with-variadic"}}).candidates[0]?.rku.id==="operator.zipWith");
 check("merge does not serialize",retrieve(kb,{query:"mergeWith",constraints:{"coordination.subscriptionPolicy":"source-first-sequential"}}).status==="no-compatible-candidate");
 for(const n of ["combineLatestWith","zipWith","mergeWith","concatWith"]){const c=retrieve(kb,{query:n}).candidates[0];check(n+" missing fingerprint explicit",c.legacyProfile===null&&c.rku.evidence.profileStatus==="missing-in-snapshot");}
});

test('OP-10 feedback, group leases and collected pairing retrieval',()=>{
 const kb=loadKnowledge(),check=(n,c)=>{if(!c)throw Error("OP-10: "+n)};
 check("integrity",validateKnowledge(kb).curatedRecords===kb.rkus.length);
 for(const [op,phrase,feedback,action,policy] of [["mergeScan","accumulate state through overlapping inner computations","inner-result-state-feedback","accumulate-from-inner-results","allow-overlap"],["switchScan","accumulate state through the latest inner computation","inner-result-state-feedback","accumulate-from-inner-results","only-latest"],["expand","recursively expand emitted values","recursive-value-expansion","recursively-expand","allow-overlap"],["groupBy","distribute values into keyed live groups","none","route-keyed-groups","notApplicable"],["zipAll","collect inner inputs then pair their values by position","none","pair-positional-input-values","notApplicable"]]){
  const exact=retrieve(kb,{query:"rxjs/operators:"+op});
  check(op+" exact",exact.status==="candidate"&&exact.candidates[0].rku.id==="operator."+op);
  check(op+" discovery",retrieve(kb,{query:phrase}).candidates.some(c=>c.rku.id==="operator."+op));
  const constraints={"feedback.policy":feedback,"value.action":action,"concurrency.innerPolicy":policy};
  if(op==="zipAll")constraints["coordination.inputSetPolicy"]="collect-until-outer-completion";
  const scoped=retrieve(kb,{query:"",constraints});
  check(op+" scoped",scoped.status==="constraint-match-within-corpus"&&scoped.candidates[0].rku.id==="operator."+op);
  check(op+" API and evidence",exact.candidates[0].api.length===2&&exact.candidates[0].api.every(a=>a.kind==="function")&&exact.candidates[0].rku.evidence.upstreamTest.ref==="7.8.2");
  check(op+" graph and completion",exact.candidates[0].topology.edges.some(e=>e.relation==="realizes"&&e.to===exact.candidates[0].rku.semanticIdentity.strategyId)&&["origin","condition","action","knowledge"].every(k=>!["not-classified","notApplicable"].includes(exact.candidates[0].rku.semanticVector.values["completion."+k])));
 }
 const merge=retrieve(kb,{query:"",constraints:{"concurrency.innerPolicy":"allow-overlap","higherOrder.inputForm":"outer-values-with-project"}});
 check("overlap with project is now ambiguous",merge.status==="ambiguous"&&["mergeMap","mergeScan","expand"].every(n=>merge.candidates.some(c=>c.rku.id==="operator."+n)));
 const state=retrieve(kb,{query:"",constraints:{"feedback.policy":"inner-result-state-feedback"}});
 check("state feedback needs admission policy",state.status==="ambiguous"&&["mergeScan","switchScan"].every(n=>state.candidates.some(c=>c.rku.id==="operator."+n)));
 const group=retrieve(kb,{query:"",constraints:{"sharing.introducesSharing":true,"grouping.connectorPolicy":"group-local-live-subject","lifetime.subscriptionScope":"per-outer-with-active-group-leases"}});
 check("group-local sharing and lease",group.status==="constraint-match-within-corpus"&&group.candidates[0].rku.id==="operator.groupBy");
 const pairing=retrieve(kb,{query:"",constraints:{"coordination.inputSetPolicy":"collect-until-outer-completion","coordination.valueRetention":"fifo-per-input"}});
 check("collected pairing",pairing.status==="constraint-match-within-corpus"&&pairing.candidates[0].rku.id==="operator.zipAll"&&pairing.candidates[0].legacyProfile===null);
 const sync=retrieve(kb,{query:"",constraints:{"feedback.policy":"synchronous-state-fold"}});
 check("synchronous fold unchanged",sync.status==="ambiguous"&&["scan","reduce"].every(n=>sync.candidates.some(c=>c.rku.id==="operator."+n)));
});


test('OP-11 buffer boundaries, membership and flush retrieval',()=>{
 const kb=loadKnowledge(),check=(n,c)=>{if(!c)throw Error("OP-11: "+n)};
 check("integrity",validateKnowledge(kb).curatedRecords===kb.rkus.length);
 for(const [op,phrase,release] of [["buffer","batch values on an external signal","persistent-control-next"],["bufferCount","batch values by count","count-threshold"],["bufferTime","batch values by elapsed time","duration-or-max-count"],["bufferToggle","collect between independently signaled openings and closings","per-opening-control-next"],["bufferWhen","collect with a regenerated closing signal","regenerated-control-next"]]){
  const exact=retrieve(kb,{query:"rxjs/operators:"+op});
  check(op+" exact",exact.status==="candidate"&&exact.candidates[0].rku.id==="operator."+op);
  check(op+" discovery",retrieve(kb,{query:phrase}).candidates.some(c=>c.rku.id==="operator."+op));
  const scoped=retrieve(kb,{query:"",constraints:{"buffering.releasePolicy":release,"value.action":"collect-batches"}});
  check(op+" scoped",scoped.status==="constraint-match-within-corpus"&&scoped.candidates[0].rku.id==="operator."+op);
  check(op+" evidence",exact.candidates[0].api.length===2&&exact.candidates[0].api.every(a=>a.kind==="function")&&exact.candidates[0].rku.evidence.upstreamTest.ref==="7.8.2"&&exact.candidates[0].legacyProfile!==null);
  check(op+" graph and completion",exact.candidates[0].topology.edges.some(e=>e.relation==="realizes"&&e.to===exact.candidates[0].rku.semanticIdentity.strategyId)&&exact.candidates[0].rku.semanticVector.values["completion.action"]==="flush-active-buffers-and-complete");
 }
 const broad=retrieve(kb,{query:"",constraints:{"value.action":"collect-batches"}});
 check("five variants ambiguous without release policy",broad.status==="ambiguous"&&broad.candidateCount===5);
 const contiguous=retrieve(kb,{query:"",constraints:{"buffering.membershipPolicy":"single-contiguous-buffer"}});
 check("persistent vs regenerated control",contiguous.status==="ambiguous"&&contiguous.candidateCount===2);
 check("count cannot claim empty array emission",retrieve(kb,{query:"bufferCount",constraints:{"buffering.emptyPolicy":"emit-active-even-empty"}}).status==="no-compatible-candidate");
 check("time scheduling only in this family",retrieve(kb,{query:"",constraints:{"value.action":"collect-batches","time.introducesScheduling":true}}).candidates[0]?.rku.id==="operator.bufferTime");
 check("terminal collection distinct",retrieve(kb,{query:"toArray",constraints:{"value.action":"collect-batches"}}).status==="no-compatible-candidate");
});

test('OP-11 systematic Batch semantic names are discovery vocabulary, not API exports',()=>{
 const kb=loadKnowledge();
 const check=(name,condition)=>{if(!condition)throw Error("OP-11 semantic naming: "+name);};
 for(const [semanticName,apiName,release] of [["batchSignal","buffer","persistent-control-next"],["batchCount","bufferCount","count-threshold"],["batchTime","bufferTime","duration-or-max-count"],["batchToggle","bufferToggle","per-opening-control-next"],["batchWhen","bufferWhen","regenerated-control-next"],["bufferSignal","buffer","persistent-control-next"]]){
  const result=retrieve(kb,{query:semanticName});
  check(semanticName+" unique discovery",result.status==="candidate"&&result.candidateCount===1&&result.candidates[0].rku.id==="operator."+apiName);
  check(semanticName+" real bindings",result.apiMatches.length===0&&result.candidates[0].api.length===2&&result.candidates[0].api.every(e=>e.name===apiName&&e.kind==="function"));
  check(semanticName+" not API",lookupApi(kb,semanticName).length===0);
  const resolved=retrieve(kb,{query:semanticName,constraints:{"value.action":"collect-batches","buffering.releasePolicy":release}});
  check(semanticName+" scoped resolution",resolved.status==="constraint-match-within-corpus"&&resolved.candidates[0].rku.id==="operator."+apiName);
 }
 check("reviewed Chunk semantic name stays distinct from Batch",retrieve(kb,{query:"chunkSignal"}).candidates[0]?.rku.id==="operator.window"&&lookupApi(kb,"chunkSignal").length===0);
});

test('OP-12 Chunk naming, shared boundary strategy and live lifetime retrieval',()=>{
 const kb=loadKnowledge(),check=(n,c)=>{if(!c)throw Error("OP-12: "+n)};
 check("integrity",validateKnowledge(kb).curatedRecords===kb.rkus.length);
 for(const [op,batch,alias,strategy,close] of [["window","buffer","chunkSignal","BND.Signal","persistent-control-next"],["windowCount","bufferCount","chunkCount","BND.Count","count-threshold"],["windowTime","bufferTime","chunkTime","BND.Time","duration-or-max-count"],["windowToggle","bufferToggle","chunkToggle","BND.Toggle","per-opening-control-next"],["windowWhen","bufferWhen","chunkWhen","BND.Closing","regenerated-control-next-or-complete"]]){
  const exact=retrieve(kb,{query:"rxjs/operators:"+op}),c=exact.candidates[0];
  check(op+" exact",exact.status==="candidate"&&c.rku.id==="operator."+op&&c.api.length===2&&c.api.every(a=>a.kind==="function"));
  const discovery=retrieve(kb,{query:alias});
  check(alias+" discovery not API",discovery.status==="candidate"&&discovery.candidateCount===1&&discovery.candidates[0].rku.id==="operator."+op&&lookupApi(kb,alias).length===0);
  const scoped=retrieve(kb,{query:"",constraints:{"boundary.segmentForm":"live-chunk-at-opening","boundary.closingPolicy":close}});
  check(op+" scoped",scoped.status==="constraint-match-within-corpus"&&scoped.candidates[0].rku.id==="operator."+op);
  check(op+" evidence",c.rku.evidence.upstreamTest.ref==="7.8.2"&&c.legacyProfile!==null&&c.topology.edges.some(e=>e.relation==="realizes"&&e.to===strategy));
  check(op+" completion",["origin","condition","action","knowledge"].every(k=>!["not-classified","notApplicable"].includes(c.rku.semanticVector.values["completion."+k])));
  const b=kb.rkus.find(r=>r.id==="operator."+batch);
  check(op+" reciprocal pairing",b.semanticIdentity.strategyId===strategy&&b.semanticNeighbors.some(n=>n.id===c.rku.id)&&c.rku.semanticNeighbors.some(n=>n.id===b.id)&&b.semanticVector.values["boundary.segmentForm"]==="batch-array-at-release");
 }
 for(const close of ["persistent-control-next","count-threshold","duration-or-max-count","per-opening-control-next"]){
  const r=retrieve(kb,{query:"",constraints:{"boundary.closingPolicy":close}});
  check(close+" requires form",r.status==="ambiguous"&&r.candidateCount===2);
 }
 check("count opening differs",retrieve(kb,{query:"windowCount",constraints:{"boundary.openingPolicy":"on-first-value-and-index-stride"}}).status==="no-compatible-candidate");
 check("control complete renews only chunkWhen",retrieve(kb,{query:"",constraints:{"boundary.closingPolicy":"regenerated-control-next-or-complete"}}).candidates[0]?.rku.id==="operator.windowWhen");
 check("alias windowSignal",retrieve(kb,{query:"windowSignal"}).candidates[0]?.rku.id==="operator.window"&&lookupApi(kb,"windowSignal").length===0);
 check("window cancellation forms",retrieve(kb,{query:"",constraints:{"windowing.cancellationPolicy":"dispose-active-subjects-without-terminal"}}).candidateCount===2&&retrieve(kb,{query:"",constraints:{"windowing.cancellationPolicy":"detach-source-without-inner-terminal"}}).candidateCount===3);
});

test('OP-13 temporal control, renewal, release and completion retrieval',()=>{
 const kb=loadKnowledge(),check=(n,c)=>{if(!c)throw Error("OP-13: "+n)};
 check("integrity",validateKnowledge(kb).curatedRecords===kb.rkus.length);
 for(const [op,phrase,form,start,busy,release,cc] of [["debounce","release the latest value after its selected quiet boundary","selected-observable-input","quiet-boundary-from-each-data-next","replace-latest-and-renew-quiet-boundary","latest-on-quiet-boundary-or-data-complete","ignore-no-release"],["debounceTime","release the latest value after fixed silence","fixed-scheduled-duration","quiet-boundary-from-each-data-next","replace-latest-and-renew-quiet-boundary","latest-on-quiet-boundary-or-data-complete","scheduled-expiry-not-completion-trigger"],["throttle","limit emissions with a selected suppression interval","selected-observable-input","idle-data-next-starts-duration","suppress-without-renewal","leading-at-idle","clear-active-without-release"],["throttleTime","limit emissions with a fixed suppression duration","fixed-scheduled-duration","idle-data-next-starts-duration","suppress-without-renewal","leading-at-idle","scheduled-expiry-not-completion-trigger"],["audit","release latest value at the active interval boundary","selected-observable-input","idle-data-next-starts-duration","replace-latest-without-renewal","latest-on-active-boundary-next","clear-active-without-release"]]){
  const exact=retrieve(kb,{query:"rxjs/operators:"+op}),c=exact.candidates[0];
  check(op+" exact",exact.status==="candidate"&&c.rku.id==="operator."+op&&c.api.length===2&&c.api.every(a=>a.kind==="function"));
  check(op+" discovery",retrieve(kb,{query:phrase}).candidates.some(x=>x.rku.id==="operator."+op));
  const scoped=retrieve(kb,{query:"",constraints:{"temporal.controlForm":form,"temporal.startPolicy":start,"temporal.activeArrivalPolicy":busy,"temporal.releasePolicy":release,"temporal.controlCompletionPolicy":cc}});
  check(op+" scoped",scoped.status==="constraint-match-within-corpus"&&scoped.candidates[0].rku.id==="operator."+op);
  check(op+" evidence",c.rku.evidence.upstreamTest.ref==="7.8.2"&&c.legacyProfile!==null&&c.topology.edges.some(e=>e.relation==="realizes"&&e.to===c.rku.semanticIdentity.strategyId));
  check(op+" completion",["origin","condition","action","knowledge"].every(k=>!["not-classified","notApplicable"].includes(c.rku.semanticVector.values["completion."+k])));
 }
 const quiet=retrieve(kb,{query:"",constraints:{"temporal.startPolicy":"quiet-boundary-from-each-data-next"}});
 check("quiet family requires control form",quiet.status==="ambiguous"&&quiet.candidateCount===2);
 const leading=retrieve(kb,{query:"",constraints:{"temporal.releasePolicy":"leading-at-idle"}});
 check("default leading family ambiguous",leading.status==="ambiguous"&&leading.candidateCount===2);
 check("audit not throttle default",retrieve(kb,{query:"throttle",constraints:{"temporal.releasePolicy":"latest-on-active-boundary-next"}}).status==="no-compatible-candidate");
 check("audit wait distinct from debounce flush",retrieve(kb,{query:"audit",constraints:{"completion.action":"flush-pending-latest-and-complete"}}).status==="no-compatible-candidate");
 check("control work not domain inner policy",retrieve(kb,{query:"debounce",constraints:{"concurrency.innerPolicy":"only-latest"}}).status==="no-compatible-candidate");
 check("dynamic duration does not introduce scheduler",retrieve(kb,{query:"debounce",constraints:{"time.introducesScheduling":true}}).status==="no-compatible-candidate");
});

test('OP-14 gating versus shifting, trigger ownership and occurrence preservation retrieval',()=>{
 const kb=loadKnowledge(), check=(n,c)=>{if(!c)throw Error("OP-14: "+n)};
 check("integrity",validateKnowledge(kb).curatedRecords===kb.rkus.length);
 for(const [op,form,behavior,pending,value,loss] of [
 ["auditTime","fixed-scheduled-duration","gating","single-latest-slot","no","potentially-lossy"],
 ["sample","persistent-observable-input","gating","single-latest-slot","no","potentially-lossy"],
 ["sampleTime","periodic-scheduled-control","gating","single-latest-slot","no","potentially-lossy"],
 ["delay","fixed-scheduled-duration-or-date","shifting","independent-per-value-controls","no","non-lossy-on-normal-drain"],
 ["delayWhen","selected-observable-input","shifting","independent-per-value-controls","yes","control-dependent"]]){
  const exact=retrieve(kb,{query:"rxjs/operators:"+op}), c=exact.candidates[0];
  check(op+" exact",exact.status==="candidate"&&c.rku.id==="operator."+op&&c.api.length===2&&c.api.every(a=>a.kind==="function"));
  check(op+" evidence",c.rku.evidence.upstreamTest.ref==="7.8.2"&&c.legacyProfile!==null&&c.topology.edges.some(e=>e.relation==="realizes"&&e.to===c.rku.semanticIdentity.strategyId));
  const constraints={"temporal.controlForm":form,"temporal.behavior":behavior,"temporal.pendingPolicy":pending,"sensitivity.value":value,"sensitivity.time":"yes","preservation.occurrences":loss};
  // auditTime shares the fixed-duration gating form with other fixed gates.
  if(op==="auditTime")constraints["temporal.releasePolicy"]="latest-on-active-boundary-next";
  const scoped=retrieve(kb,{query:"",constraints});
  check(op+" scoped",scoped.status==="constraint-match-within-corpus"&&scoped.candidates[0].rku.id==="operator."+op);
  check(op+" discovery",retrieve(kb,{query:c.rku.semanticVocabulary[0].terms[0]}).candidates.some(x=>x.rku.id===c.rku.id));
 }
 const shifts=retrieve(kb,{query:"",constraints:{"temporal.behavior":"shifting"}});
 check("shifting requires control form",shifts.status==="ambiguous"&&shifts.candidateCount===2);
 check("preservation requirement selects fixed delay",retrieve(kb,{query:"",constraints:{"temporal.behavior":"shifting","preservation.occurrences":"non-lossy-on-normal-drain"}}).candidates[0]?.rku.id==="operator.delay");
 check("no preservation guarantee for delayWhen",retrieve(kb,{query:"delayWhen",constraints:{"preservation.occurrences":"non-lossy-on-normal-drain"}}).status==="no-compatible-candidate");
 check("sample control completion is not permission",retrieve(kb,{query:"sample",constraints:{"temporal.controlCompletionPolicy":"ignore-no-release"}}).status==="constraint-match-within-corpus");
 check("dynamic timing need not schedule",retrieve(kb,{query:"delayWhen",constraints:{"time.introducesScheduling":true}}).status==="no-compatible-candidate");
 check("previously unclassified records are not false",retrieve(kb,{query:"map",constraints:{"sensitivity.value":"no"}}).status==="no-compatible-candidate");
});


test('OP-15 time measurement, scheduling targets, source selection and occurrence preservation',()=>{
 const kb=loadKnowledge(),check=(n,c)=>{if(!c)throw Error('OP-15: '+n)};
 check('integrity',validateKnowledge(kb).curatedRecords===kb.rkus.length);
 for(const [op,behavior,measurement,target,scheduling,loss] of [
 ['timeInterval','measurement','elapsed-since-connection-or-previous-next','notApplicable',false,'non-lossy-on-normal-drain'],
 ['timestamp','measurement','current-observation-time','notApplicable',false,'non-lossy-on-normal-drain'],
 ['observeOn','delivery-scheduling','notApplicable','downstream-notifications',true,'non-lossy-on-normal-drain'],
 ['subscribeOn','connection-scheduling','notApplicable','upstream-connection',true,'non-lossy-after-connection'],
 ['raceWith','source-race','notApplicable','notApplicable',false,'potentially-lossy']]){
  const result=retrieve(kb,{query:'rxjs/operators:'+op}),c=result.candidates[0];
  check(op+' exact',result.status==='candidate'&&c.rku.id==='operator.'+op&&c.api.length===2&&c.api.every(a=>a.kind==='function'));
  check(op+' evidence',c.rku.evidence.upstreamTest.ref==='7.8.2'&&c.topology.edges.some(e=>e.relation==='realizes'&&e.to===c.rku.semanticIdentity.strategyId)&&(op==='raceWith'?c.legacyProfile===null:c.legacyProfile!==null));
  const found=retrieve(kb,{query:'',constraints:{'temporal.behavior':behavior,'time.measurementPolicy':measurement,'scheduling.target':target,'time.introducesScheduling':scheduling,'sensitivity.value':'no','sensitivity.time':'yes','preservation.occurrences':loss,...(op==='raceWith'?{'coordination.apiParameterization':'with-variadic'}:{})}});
  check(op+' discriminated',found.status==='constraint-match-within-corpus'&&found.candidates[0].rku.id==='operator.'+op);
 }
 check('measure requires a clock semantics choice',retrieve(kb,{query:'',constraints:{'temporal.behavior':'measurement'}}).candidateCount===2);
 check('observeOn schedules terminal error',retrieve(kb,{query:'observeOn',constraints:{'termination.errorPolicy':'schedule-error-and-teardown'}}).status==='constraint-match-within-corpus');
 check('clock read is not scheduling',retrieve(kb,{query:'timestamp',constraints:{'time.introducesScheduling':true}}).status==='no-compatible-candidate');
 check('raceWith missing fingerprint explicit',retrieve(kb,{query:'raceWith'}).candidates[0].rku.evidence.profileStatus==='missing-in-snapshot');
});


test('OP-16 recovery trigger, target, permission and budget retrieval',()=>{
 const kb=loadKnowledge(),check=(n,c)=>{if(!c)throw Error('OP-16: '+n)};
 check('integrity',validateKnowledge(kb).curatedRecords===kb.rkus.length);
 for(const [op,trigger,target,permission,budget] of [["catchError","error","selected-replacement","selector","notApplicable"],["retry","error","same-source","budget-immediate","additional-reconnections"],["repeat","complete","same-source","budget-immediate","total-executions"],["onErrorResumeNextWith","error-or-complete","next-declared-source","sequence-position","fixed-input-list"],["retryWhen","error","same-source","persistent-error-notifier","control-defined"]]){
 const exact=retrieve(kb,{query:'rxjs:'+op}),c=exact.candidates[0];
 check(op+' exact',exact.status==='candidate'&&c.rku.id==='operator.'+op&&c.api.length===(op==='onErrorResumeNextWith'?1:2)&&c.api.every(a=>a.kind==='function'));
 check(op+' evidence',c.rku.evidence.upstreamTest.ref==='7.8.2'&&c.topology.edges.some(e=>e.relation==='realizes'&&e.to===c.rku.semanticIdentity.strategyId));
 check(op+' discover',retrieve(kb,{query:c.rku.semanticVocabulary[0].terms[0]}).candidates.some(x=>x.rku.id===c.rku.id));
 const selected=retrieve(kb,{query:'',constraints:{'binding.callForm':'pipeable','recovery.trigger':trigger,'recovery.target':target,'recovery.permission':permission,'recovery.budget':budget}});
 check(op+' discriminated',selected.status==='constraint-match-within-corpus'&&selected.candidates[0].rku.id===c.rku.id);
 }
 const ambiguous=retrieve(kb,{query:'',constraints:{'recovery.trigger':'error','recovery.target':'same-source'},limit:1});
 check('retry policy ambiguous until permission chosen',ambiguous.status==='ambiguous'&&ambiguous.candidateCount===2&&ambiguous.truncated);
 check('retry does not repeat normal completion',retrieve(kb,{query:'retry',constraints:{'recovery.trigger':'complete'}}).status==='no-compatible-candidate');
 check('repeat counts total executions',retrieve(kb,{query:'repeat',constraints:{'recovery.budget':'additional-reconnections'}}).status==='no-compatible-candidate');
 check('static resume distinct',retrieve(kb,{query:'rxjs:onErrorResumeNext'}).candidates[0].rku.id==='source.onErrorResumeNext');
});


test('OP-17 sharing scope, connector, reset and notification representation retrieval',()=>{
 const kb=loadKnowledge(),check=(n,c)=>{if(!c)throw Error('OP-17: '+n)};
 check('integrity',validateKnowledge(kb).curatedRecords===kb.rkus.length);
 for(const [op,scope,connector,protocol] of [["share","across-output-subscribers","live-subject","notApplicable"],["shareReplay","across-output-subscribers","replay-subject","notApplicable"],["connect","within-selector-scope","live-subject","notApplicable"],["materialize","notApplicable","notApplicable","encode-notification-as-data"],["dematerialize","notApplicable","notApplicable","decode-data-as-notification"]]){
 const exact=retrieve(kb,{query:'rxjs:'+op}),c=exact.candidates[0];
 check(op+' exact',exact.status==='candidate'&&c.rku.id==='operator.'+op&&c.api.length===2&&c.api.every(a=>a.kind==='function'));
 check(op+' evidence',c.rku.evidence.upstreamTest.ref==='7.8.2'&&c.topology.edges.some(e=>e.relation==='realizes'&&e.to===c.rku.semanticIdentity.strategyId));
 check(op+' discover',retrieve(kb,{query:c.rku.semanticVocabulary[0].terms[0]}).candidates.some(x=>x.rku.id===c.rku.id));
 const selected=retrieve(kb,{query:'',constraints:{'sharing.scope':scope,'sharing.connectorPolicy':connector,'protocol.representationPolicy':protocol,...(op==='share'||op==='shareReplay'?{'sharing.activationPolicy':'first-subscriber'}:{})}});
 check(op+' discriminated',selected.status==='constraint-match-within-corpus'&&selected.candidates[0].rku.id===c.rku.id);
 }
 const ambiguous=retrieve(kb,{query:'',constraints:{'sharing.scope':'across-output-subscribers'},limit:1});
 const shared=retrieve(kb,{query:'',constraints:{'sharing.scope':'across-output-subscribers'},limit:20});
 check('sharing scope remains ambiguous even at limit one',ambiguous.status==='ambiguous'&&ambiguous.candidateCount===shared.candidateCount&&ambiguous.truncated);
 assert.equal(shared.candidates.filter(c=>c.rku.id.startsWith('operator.')).length,8);
 assert.deepEqual(shared.candidates.filter(c=>c.rku.id.startsWith('source.')).map(c=>c.rku.id),['source.bindCallback','source.bindNodeCallback','source.connectable','source.webSocket']);
 check('shareReplay default not reset on zero consumers',retrieve(kb,{query:'shareReplay',constraints:{'sharing.zeroConsumerPolicy':'reset-and-disconnect'}}).status==='no-compatible-candidate');
 check('connect scope not cross-subscriber',retrieve(kb,{query:'connect',constraints:{'sharing.scope':'across-output-subscribers'}}).status==='no-compatible-candidate');
 check('materialize does not decode',retrieve(kb,{query:'materialize',constraints:{'protocol.representationPolicy':'decode-data-as-notification'}}).status==='no-compatible-candidate');
});


test('OP-18 projection specialization and delegation retrieval',()=>{
 const kb=loadKnowledge(),check=(n,c)=>{if(!c)throw Error('OP-18: '+n)};
 check('integrity',validateKnowledge(kb).curatedRecords===kb.rkus.length);
 for(const [op,parent,mode,role,policy] of [["mapTo","map","constant-value","ordinary-next-value","notApplicable"],["pluck","map","property-path","ordinary-next-value","notApplicable"],["concatMapTo","concatMap","constant-inner-input","inner-input-to-connect","queue"],["mergeMapTo","mergeMap","constant-inner-input","inner-input-to-connect","allow-overlap"],["switchMapTo","switchMap","constant-inner-input","inner-input-to-connect","only-latest"]]){
 const exact=retrieve(kb,{query:'rxjs:'+op}),c=exact.candidates[0];
 check(op+' exact',exact.status==='candidate'&&c.rku.id==='operator.'+op&&c.api.length===2&&c.api.every(a=>a.kind==='function'&&a.deprecation.status==='deprecated-in-7.8.2'));
 check(op+' evidence',c.rku.evidence.delegateImplementation.ref==='7.8.2'&&c.legacyProfile!==null&&c.topology.edges.some(e=>e.relation==='realizes'&&e.to===c.rku.semanticIdentity.strategyId));
 check(op+' discover',retrieve(kb,{query:c.rku.semanticVocabulary[0].terms[0]}).candidates.some(x=>x.rku.id===c.rku.id));
 const found=retrieve(kb,{query:'',constraints:{'projection.mode':mode,'projection.outputRole':role,'concurrency.innerPolicy':policy}});
 check(op+' discriminated',found.status==='constraint-match-within-corpus'&&found.candidates[0].rku.id===c.rku.id);
 check(op+' specializes parent',c.rku.semanticNeighbors.some(n=>n.id==='operator.'+parent&&n.relationship==='specializes'));
 check(parent+' reciprocal',retrieve(kb,{query:parent}).candidates[0].rku.semanticNeighbors.some(n=>n.id===c.rku.id&&n.relationship==='generalizes'));
 }
 const fixed=retrieve(kb,{query:'',constraints:{'projection.mode':'constant-inner-input'},limit:1});
 check('fixed inner requires concurrency policy',fixed.status==='ambiguous'&&fixed.candidateCount===3&&fixed.truncated);
 check('mapTo does not flatten an Observable-valued constant',retrieve(kb,{query:'mapTo',constraints:{'projection.outputRole':'inner-input-to-connect'}}).status==='no-compatible-candidate');
 check('general map not fixed constant',retrieve(kb,{query:'map',constraints:{'projection.mode':'constant-value'}}).status==='no-compatible-candidate');
 check('switchMapTo is not queue',retrieve(kb,{query:'switchMapTo',constraints:{'concurrency.innerPolicy':'queue'}}).status==='no-compatible-candidate');
});

test('OP-19 canonical alias resolution, repetition permission and timeout replacement',()=>{
 const kb=loadKnowledge(),check=(n,c)=>{if(!c)throw Error('OP-19: '+n)};
 check('integrity',validateKnowledge(kb).curatedRecords===kb.rkus.length);
 for(const [alias,canonical] of [['combineAll','combineLatestAll'],['exhaust','exhaustAll'],['flatMap','mergeMap']]){
  for(const entry of ['rxjs','rxjs/operators']){
   const result=retrieve(kb,{query:entry+':'+alias});
   check(alias+' canonical '+entry,result.status==='candidate'&&result.candidateCount===1&&result.candidates[0].rku.id==='operator.'+canonical&&result.uncoveredApi.length===0);
   check(alias+' binding evidence',result.apiMatches[0].canonicalRkuId==='operator.'+canonical&&result.apiMatches[0].aliasOf===canonical&&result.apiMatches[0].deprecation.status==='deprecated-in-7.8.2');
  }
  check(alias+' no duplicate vector',!kb.rkus.some(x=>x.id==='operator.'+alias));
  check(alias+' identical canonical vector',JSON.stringify(retrieve(kb,{query:alias}).candidates[0].rku.semanticVector)===JSON.stringify(retrieve(kb,{query:canonical}).candidates[0].rku.semanticVector));
 }
 for(const [op,dimension,value] of [['repeatWhen','recovery.permission','persistent-completion-notifier'],['timeoutWith','time.deadlineOutcome','fixed-replacement']]){
  const exact=retrieve(kb,{query:'rxjs:'+op}),c=exact.candidates[0];
  check(op+' exact',exact.status==='candidate'&&c.rku.id==='operator.'+op&&c.api.length===2&&c.api.every(a=>a.kind==='function'));
  check(op+' evidence',c.rku.evidence.upstreamTest.ref==='7.8.2'&&c.rku.evidence.relatedImplementation.ref==='7.8.2');
  const selected=retrieve(kb,{query:'',constraints:{[dimension]:value}});
  check(op+' unique policy',selected.status==='constraint-match-within-corpus'&&selected.candidates[0].rku.id==='operator.'+op);
 }
 check('completion repetition requires permission choice',retrieve(kb,{query:'',constraints:{'recovery.trigger':'complete','recovery.target':'same-source'}}).candidateCount===2);
 check('timeout replacement not default error',retrieve(kb,{query:'timeoutWith',constraints:{'time.deadlineOutcome':'error'}}).status==='no-compatible-candidate');
});

test('OP-20 explicit activation and connector retention',()=>{
 const kb=loadKnowledge(),check=(n,c)=>{if(!c)throw Error('OP-20: '+n)};
 check('integrity',validateKnowledge(kb).curatedRecords===kb.rkus.length);
 for(const [op,connector] of [['multicast','configurable-subject'],['publish','live-subject'],['publishBehavior','behavior-subject'],['publishLast','async-subject'],['publishReplay','replay-subject']]){
  const exact=retrieve(kb,{query:'rxjs:'+op}),c=exact.candidates[0];
  check(op+' exact',exact.status==='candidate'&&c.rku.id==='operator.'+op&&c.api.length===2&&c.api.every(a=>a.deprecation.status==='deprecated-in-7.8.2'));
  check(op+' source evidence',c.rku.evidence.upstreamTest.ref==='7.8.2'&&c.legacyProfile!==null);
  const selected=retrieve(kb,{query:'',constraints:{'binding.callForm':'pipeable','sharing.activationPolicy':'explicit-connect','sharing.connectorPolicy':connector}});
  check(op+' selection',selected.status==='constraint-match-within-corpus'&&selected.candidates[0].rku.id===c.rku.id);
 }
 const manual=retrieve(kb,{query:'',constraints:{'sharing.activationPolicy':'explicit-connect'}});
 check('manual activation alone ambiguous',manual.status==='ambiguous'&&manual.candidateCount===6);
 check('publish not automatic',retrieve(kb,{query:'publish',constraints:{'sharing.activationPolicy':'first-subscriber'}}).status==='no-compatible-candidate');
 check('current is not replay history',retrieve(kb,{query:'publishBehavior',constraints:{'sharing.replayPolicy':'bounded-or-unbounded-history'}}).status==='no-compatible-candidate');
});


test('OP-21 qualified legacy pipeable combinations and parameterization retrieval',()=>{
 const kb=loadKnowledge(),check=(n,c)=>{if(!c)throw Error('OP-21: '+n)};
 check('integrity',validateKnowledge(kb).curatedRecords===kb.rkus.length);
 for(const [name,mode] of [["combineLatest","legacy-list-and-selector"],["concat","legacy-admission-scheduler"],["merge","legacy-cap-and-admission-scheduler"],["race","legacy-list-normalization"],["zip","legacy-selector-array-overload-mismatch"]]){
  const exact=retrieve(kb,{query:'rxjs/operators:'+name}),c=exact.candidates[0];
  check(name+' exact pipeable',exact.status==='candidate'&&c.rku.id==='operator.'+name&&c.api.length===1&&c.api[0].deprecation.status==='deprecated-in-7.8.2');
  const root=retrieve(kb,{query:'rxjs:'+name});
  const ambiguous=retrieve(kb,{query:name});
  check(name+' unqualified binding ambiguity',ambiguous.status==='ambiguous');
  check(name+' distinct static record',root.status==='candidate'&&root.candidates[0].rku.id==='source.'+name);
  assert.deepEqual(ambiguous.candidates.map(x=>x.rku.id).sort(),['operator.'+name,'source.'+name]);
  assert.deepEqual(ambiguous.uncoveredApi,[]);
  const parent=retrieve(kb,{query:name+'With'}).candidates[0].rku;
  check(name+' distinct API and same default core',c.rku.semanticVector.values['coordination.apiParameterization']===mode&&parent.semanticVector.values['coordination.apiParameterization']==='with-variadic'&&Object.entries(parent.semanticVector.values).every(([k,v])=>k==='coordination.apiParameterization'||c.rku.semanticVector.values[k]===v));
  check(name+' reciprocal relation',parent.semanticNeighbors.some(n=>n.id===c.rku.id)&&c.rku.semanticNeighbors.some(n=>n.id===parent.id));
  const selected=retrieve(kb,{query:'',constraints:{'coordination.apiParameterization':mode}});check(name+' parameterization retrieval',selected.status==='constraint-match-within-corpus'&&selected.candidates[0].rku.id===c.rku.id);
 }
});

test('OP-22 pipeable coverage, qualified alias, partition and connection policies',()=>{
 const kb=loadKnowledge(),check=(n,c)=>{if(!c)throw Error('OP-22: '+n)};
 check('pipeable identities',kb.rkus.filter(r=>r.id.startsWith('operator.')).length===110);
 const bindings=kb.apiIndex.entries.filter(e=>e.entryPoint==='rxjs/operators'&&/^[a-z]/.test(e.name));
 check('113 operator-entry-point functions plus one root-only pipeable',bindings.length===113&&bindings.every(e=>kb.rkus.some(r=>r.semanticIdentity.apiIds.includes(e.id)||e.canonicalRkuId===r.id))&&kb.rkus.some(r=>r.semanticIdentity.apiIds.includes('rxjs:onErrorResumeNextWith')));
 check('four exact alias names',new Set(kb.apiIndex.entries.filter(e=>e.canonicalRkuId).map(e=>e.name)).size===4);
 check('resume exact alias',retrieve(kb,{query:'rxjs/operators:onErrorResumeNext'}).candidates[0].rku.id==='operator.onErrorResumeNextWith');
 for(const n of ['partition','onErrorResumeNext'])check(n+' static separate',retrieve(kb,{query:'rxjs:'+n}).candidates[0].rku.id==='source.'+n&&retrieve(kb,{query:n}).status==='ambiguous');
 check('partition independent',retrieve(kb,{query:'rxjs/operators:partition'}).candidates[0].rku.semanticVector.values['lifetime.subscriptionScope']==='per-branch-subscription');
 check('refCount inherited',retrieve(kb,{query:'refCount'}).candidates[0].rku.semanticVector.values['sharing.connectorPolicy']==='inherited-connectable');
 for(const n of ['scan','reduce'])check(n+' shared fold',retrieve(kb,{query:n}).candidates[0].rku.evidence.delegateImplementation.path.endsWith('scanInternals.ts'));
});

test('refCount shares the supplied connectable across separate compositions', () => {
  const kb = loadKnowledge()
  validateKnowledge(kb)
  const select = (query, scope) => retrieve(kb, {
    query,
    constraints: { 'lifetime.subscriptionScope': scope }
  })

  const inherited = select('', 'per-existing-connectable')
  assert.equal(inherited.candidateCount, 1)
  assert.equal(inherited.candidates[0].rku.id, 'operator.refCount')
  assert.equal(select('rxjs/operators:refCount', 'per-composed-shared-instance').candidateCount, 0)
  assert.equal(select('rxjs:share', 'per-existing-connectable').candidateCount, 0)
  assert.equal(select('rxjs:share', 'per-composed-shared-instance').candidateCount, 1)
})

test('SRC-01 resolves the five source strategies by public API, intention and policy', () => {
  const kb = loadKnowledge()
  const sources = [
    ['of', 'emit-arguments', 'send the whole list as one value'],
    ['from', 'adapt-input', 'send the elements of an array separately'],
    ['defer', 'call-factory', 'create a fresh iterator for each connection'],
    ['generate', 'iterate-state', 'double the state until a limit'],
    ['range', 'count-up', 'produce consecutive page numbers']
  ]
  for (const [name, policy, intention] of sources) {
    const id = 'source.' + name
    for (const query of [name, 'rxjs:' + name, intention]) {
      const result = retrieve(kb, { query })
      assert.equal(result.candidates[0]?.rku.id, id, query)
      assert.deepEqual(result.candidates[0].api.map(e => e.id), ['rxjs:' + name])
    }
    const constraints = { 'source.productionPolicy': policy }
    const selected = retrieve(kb, { query: '', constraints })
    assert.equal(selected.status, 'constraint-match-within-corpus')
    const { rku, topology, legacyProfile } = selected.candidates[0]
    assert.equal(rku.id, id)
    for (const { phrase } of rku.semanticIntentions) {
      assert.equal(retrieve(kb, {query: phrase}).candidates[0].rku.id, id, phrase)
    }
    assert.equal(legacyProfile.operator, name)
    assert.equal(rku.semanticIdentity.externalTopology, '0 → 1')
    assert.equal(topology.edges.some(e => e.to === 'topology:Production'), ['of','from','defer'].includes(name))
    assert.ok(rku.semanticIntentions.length >= 3 && rku.domainExamples.length && rku.semanticNeighbors.length)
    assert.equal(retrieve(kb, {query: 'rxjs/operators:' + name}).status, 'no-match')
    assert.equal(retrieve(kb, {query: name, constraints: {'source.productionPolicy': 'notApplicable'}}).status, 'no-compatible-candidate')
  }
  const broad = retrieve(kb, {query: 'create a sequence', limit: 1})
  assert.equal(broad.candidateCount, 5)
  assert.equal(broad.status, 'ambiguous')
  assert.equal(broad.truncated, true)
  assert.equal(retrieve(kb, {query: 'a bag of stones from home'}).candidateCount, 0)
})

test('SRC-01 rejects fabricated source evidence and conflicting policies', () => {
  const kb = loadKnowledge()
  const unit = kb.rkus.find(r => r.id === 'source.range')
  unit.semanticIdentity.implementationId = 'implementation:range'
  assert.throws(() => validateKnowledge(kb), /source topology/)
  unit.semanticIdentity.implementationId = null
  unit.semanticVector.values['source.productionPolicy'] = 'emit-arguments'
  assert.throws(() => validateKnowledge(kb), /source strategy/)
})

test('all qualified bindings and plan totals agree with the current source and pipeable inventory', () => {
  const kb = loadKnowledge()
  const plan = JSON.parse(readFileSync(new URL('../docs/operator-implementation-plan.json', import.meta.url), 'utf8'))
  const pipeables = [...plan.pipeable.initialReviewed, ...plan.pipeable.sessions.flatMap(s => s.entries)]
  const sources = plan.sourceTrack.sessions.flatMap(s => s.entries)
  assert.equal(plan.pipeable.remainingNames, plan.pipeable.progress.remainingNames)
  assert.equal(plan.pipeable.sessionCount, plan.pipeable.sessions.length)
  const expected = new Map()
  for (const [entries, track] of [[pipeables, plan.pipeable], [sources, plan.sourceTrack]]) {
    const reviewed = entries.filter(e => e.status === 'reviewed' || e.status === 'verified')
    assert.equal(new Set(entries.map(e => e.name)).size, track.totalNames ?? track.entryCount)
    assert.equal(reviewed.length, track.progress.reviewedNames)
    assert.equal(entries.length - reviewed.length, track.progress.remainingNames)
    assert.equal(reviewed.filter(e => e.runtimeVerification === 'passed').length, track.progress.verifiedNames)
    for (const entry of reviewed) {
      const unit = kb.rkus.find(r => r.id === entry.rkuId)
      assert.ok(unit, entry.name)
      const bindings = entry.apiIds ?? (entry.apiId ? [entry.apiId] : unit.semanticIdentity.apiIds)
      for (const key of bindings) {
        assert.ok(!expected.has(key), key)
        expected.set(key, unit.id)
      }
    }
  }
  assert.equal(new Set(expected.values()).size, kb.rkus.length)
  const summary = readFileSync(new URL('../README.md', import.meta.url), 'utf8')
  for (const [label, entries] of [['Pipeable operators', pipeables], ['Sources and static APIs', sources]]) {
    const reviewed = entries.filter(e => e.status === 'reviewed' || e.status === 'verified')
    const unique = new Set(reviewed.map(e => e.rkuId)).size
    const verified = reviewed.filter(e => e.runtimeVerification === 'passed').length
    const row = [label, reviewed.length + ' / ' + entries.length, unique, reviewed.length - unique, verified]
    assert.ok(summary.includes('| ' + row.join(' | ') + ' |'), 'Stale README coverage for ' + label)
  }
  assert.ok(summary.includes('Semantic registry ' + kb.registry.schemaVersion))
  assert.equal(expected.size, 253)
  assert.equal(kb.apiIndex.entries.length, 365)
  for (const { id } of kb.apiIndex.entries) {
    const result = retrieve(kb, {query: id})
    assert.equal(result.status, expected.has(id) ? 'candidate' : 'api-only', id)
    assert.equal(result.candidates[0]?.rku.id, expected.get(id), id)
  }
})

test('SRC-02 resolves all five root adapters with their own intentions, evidence and graph limits', () => {
  const kb = loadKnowledge()
  const adapters = [
    ['fromEvent', 'listen-named-event', 'events'],
    ['fromEventPattern', 'register-handler', 'events'],
    ['bindCallback', 'bind-result-callback', 'callbacks'],
    ['bindNodeCallback', 'bind-error-first-callback', 'callbacks'],
    ['using', 'acquire-and-release', 'using']
  ]
  for (const [name, policy, suite] of adapters) {
    const id = 'source.' + name
    const constraints = { 'source.productionPolicy': policy }
    const selected = retrieve(kb, {query: '', constraints})
    assert.equal(selected.status, 'constraint-match-within-corpus')
    const { rku, topology, legacyProfile, api } = selected.candidates[0]
    assert.equal(rku.id, id)
    assert.deepEqual(api.map(entry => entry.id), ['rxjs:' + name])
    assert.equal(api[0].deprecation.status, name === 'fromEvent' ? 'overloads-only' : 'not-deprecated')
    assert.equal(legacyProfile?.operator ?? null, name === 'using' ? null : name)
    assert.equal(topology.edges.some(e => e.to === 'topology:Production'), name === 'fromEvent')
    assert.equal(rku.semanticIdentity.externalTopology, '0 → 1')
    assert.ok(rku.semanticIntentions.length >= 3 && rku.domainExamples.length && rku.semanticNeighbors.length)
    for (const query of [name, 'rxjs:' + name, ...rku.semanticIntentions.map(i => i.phrase)]) {
      assert.equal(retrieve(kb, {query}).candidates[0]?.rku.id, id, query)
    }
    assert.equal(retrieve(kb, {query: 'rxjs/operators:' + name}).status, 'no-match')
    assert.equal(rku.evidence.report, 'docs/SRC-02.md')
    assert.equal(rku.evidence.runtimeTest, 'test/' + suite + '.test.ts')
    for (const file of [rku.evidence.report, rku.evidence.runtimeTest]) {
      assert.ok(readFileSync(new URL('../' + file, import.meta.url), 'utf8').includes(name), file)
    }
    for (const ref of [rku.evidence.implementation, rku.evidence.upstreamTest, ...rku.evidence.dependencies]) {
      assert.match(ref.blob, /^[a-f0-9]{40}$/)
      assert.equal(ref.url, 'https://github.com/ReactiveX/rxjs/blob/7.8.2/' + ref.path)
    }
  }
  const broad = retrieve(kb, {query: 'adapt an external API', limit: 1})
  assert.equal(broad.status, 'ambiguous')
  assert.equal(broad.candidateCount, 5)
  assert.equal(broad.truncated, true)
  assert.equal(retrieve(kb, {query: 'measure distance using meters'}).candidateCount, 0)
})

test('SRC-02 distinguishes registration, result shape, sharing and release by constraint', () => {
  const kb = loadKnowledge()
  const matching = constraints => retrieve(kb, {query: '', constraints}).candidates.map(c => c.rku.id)
  const event = {'source.adapterKind': 'event', 'sharing.introducesSharing': false}
  const callback = {'source.adapterKind': 'callback', 'lifetime.subscriptionScope': 'per-bound-invocation',
    'sharing.connectorPolicy': 'async-subject', 'sharing.zeroConsumerPolicy': 'keep-active'}
  assert.deepEqual(matching(event), ['source.fromEvent', 'source.fromEventPattern'])
  assert.deepEqual(matching({...event, 'source.zeroArgumentResult': 'undefined-value'}), ['source.fromEvent'])
  assert.deepEqual(matching({...event, 'source.zeroArgumentResult': 'empty-array'}), ['source.fromEventPattern'])
  assert.deepEqual(matching(callback), ['source.bindCallback', 'source.bindNodeCallback'])
  assert.deepEqual(matching({...callback, 'source.callbackConvention': 'all-arguments-as-data'}), ['source.bindCallback'])
  assert.deepEqual(matching({...callback, 'source.callbackConvention': 'error-first-non-nullish',
    'sharing.errorResetPolicy': 'retain'}), ['source.bindNodeCallback'])
  assert.deepEqual(matching({...callback, 'sharing.introducesSharing': false}), [])
  const release = {'source.adapterKind': 'resource', 'cancellation.policy': 'close-source-then-release-resource'}
  assert.deepEqual(matching(release), ['source.using'])
  assert.equal(retrieve(kb, {query: 'defer', constraints: release}).status, 'no-compatible-candidate')
})

test('SRC-02 rejects invented profile evidence and unrelated verification references', () => {
  const kb = loadKnowledge()
  const {evidence} = kb.rkus.find(r => r.id === 'source.using')
  evidence.profileOperator = 'using'
  assert.throws(() => validateKnowledge(kb), /missing profile/)
  evidence.profileOperator = null
  evidence.upstreamTest = kb.rkus.find(r => r.id === 'source.fromEvent').evidence.upstreamTest
  assert.throws(() => validateKnowledge(kb), /source verification/)
})

test('SRC-03 resolves each root source, its intentions and its actual 7.8.2 implementation and spec', () => {
  const kb = loadKnowledge()
  const mappings = [
    ['interval', 'count-every-period', 'observable/interval', 'observables/interval', 'time-sources'],
    ['timer', 'count-from-due-time', 'observable/timer', 'observables/timer', 'time-sources'],
    ['animationFrames', 'measure-animation-frames', 'observable/dom/animationFrames', 'observables/dom/animationFrames', 'animation-frames'],
    ['scheduled', 'schedule-input', 'scheduled/scheduled', 'scheduled/scheduled', 'scheduled'],
    ['iif', 'choose-input-on-subscription', 'observable/iif', 'observables/if', 'iif']
  ]
  for (const [name, policy, implementation, spec, suite] of mappings) {
    const id = 'source.' + name
    const result = retrieve(kb, {query: '', constraints: {'source.productionPolicy': policy}})
    assert.equal(result.status, 'constraint-match-within-corpus')
    const {rku, api, topology, legacyProfile} = result.candidates[0]
    assert.equal(rku.id, id)
    assert.equal(rku.semanticIdentity.externalTopology, '0 → 1')
    assert.deepEqual(api.map(entry => entry.id), ['rxjs:' + name])
    assert.equal(api[0].deprecation.status, name === 'timer' ? 'overloads-only' : 'not-deprecated')
    assert.equal(topology.edges.some(edge => edge.to === 'topology:Production'), ['timer', 'interval'].includes(name))
    assert.equal(legacyProfile?.operator ?? null, ['animationFrames', 'scheduled'].includes(name) ? null : name)
    assert.equal(rku.evidence.implementation.path, 'src/internal/' + implementation + '.ts')
    assert.equal(rku.evidence.upstreamTest.path, 'spec/' + spec + '-spec.ts')
    assert.equal(rku.evidence.report, 'docs/SRC-03.md')
    assert.equal(rku.evidence.runtimeTest, 'test/' + suite + '.test.ts')
    for (const path of [rku.evidence.report, rku.evidence.runtimeTest]) {
      assert.ok(readFileSync(new URL('../' + path, import.meta.url), 'utf8').includes(name), path)
    }
    for (const ref of [rku.evidence.implementation, rku.evidence.upstreamTest, ...rku.evidence.dependencies]) {
      assert.match(ref.blob, /^[a-f0-9]{40}$/)
      assert.equal(ref.url, 'https://github.com/ReactiveX/rxjs/blob/7.8.2/' + ref.path)
    }
    assert.ok(rku.semanticIntentions.length >= 3 && rku.domainExamples.length && rku.semanticNeighbors.length)
    for (const query of [name, 'rxjs:' + name, ...rku.semanticIntentions.map(i => i.phrase)]) {
      assert.equal(retrieve(kb, {query}).candidates[0]?.rku.id, id, query)
    }
    assert.equal(retrieve(kb, {query: 'rxjs/operators:' + name}).status, 'no-match')
  }
})

test('SRC-03 distinguishes first due time, repeat capability and the default completion policy', () => {
  const kb = loadKnowledge()
  const broad = retrieve(kb, {query: 'create a time source', limit: 1})
  assert.equal(broad.status, 'ambiguous')
  assert.equal(broad.candidateCount, 3)
  assert.equal(broad.truncated, true)
  const matching = constraints => retrieve(kb, {query: '', constraints}).candidates.map(c => c.rku.id)
  const tick = {'scheduling.target': 'counter-ticks', 'time.introducesScheduling': true}
  assert.deepEqual(matching(tick), ['source.interval', 'source.timer'])
  assert.deepEqual(matching({...tick, 'source.firstDuePolicy': 'after-one-period',
    'source.repeatPolicy': 'every-period', 'termination.completionPolicy': 'no-natural-completion'}), ['source.interval'])
  assert.deepEqual(matching({...tick, 'source.firstDuePolicy': 'relative-delay-or-date',
    'source.repeatPolicy': 'optional-period', 'termination.completionPolicy': 'complete-after-first-tick'}), ['source.timer'])
  assert.deepEqual(matching({...tick, 'source.firstDuePolicy': 'next-host-frame'}), [])
  assert.deepEqual(matching({'source.repeatPolicy': 'request-next-frame',
    'scheduling.target': 'host-frame-request', 'cancellation.policy': 'cancel-pending-frame'}), ['source.animationFrames'])
  assert.deepEqual(matching({'scheduling.target': 'input-protocol-dependent',
    'time.introducesScheduling': true, 'lifetime.subscriptionScope': 'input-dependent'}), ['source.scheduled'])
  assert.deepEqual(matching({'source.productionPolicy': 'choose-input-on-subscription',
    'sharing.introducesSharing': false, 'time.introducesScheduling': false, 'cancellation.policy': 'release-selected-input'}), ['source.iif'])
  assert.equal(retrieve(kb, {query: 'iif', constraints: {'time.introducesScheduling': true}}).status, 'no-compatible-candidate')
})

test('SRC-03 rejects a guessed spec name, a mismatched implementation and fabricated frame topology', () => {
  const kb = loadKnowledge()
  const choice = kb.rkus.find(r => r.id === 'source.iif')
  const spec = choice.evidence.upstreamTest
  const original = {...spec}
  spec.path = 'spec/observables/iif-spec.ts'
  choice.evidence.upstreamTestReference = spec.url = 'https://github.com/ReactiveX/rxjs/blob/7.8.2/' + spec.path
  assert.throws(() => validateKnowledge(kb), /source verification/)
  Object.assign(spec, original)
  choice.evidence.upstreamTestReference = spec.url
  const frames = kb.rkus.find(r => r.id === 'source.animationFrames')
  const ref = frames.evidence.implementation
  frames.evidence.implementation = choice.evidence.implementation
  assert.throws(() => validateKnowledge(kb), /source strategy/)
  frames.evidence.implementation = ref
  frames.semanticIdentity.implementationId = 'implementation:animationFrames'
  assert.throws(() => validateKnowledge(kb), /source topology/)
})

test('SRC-04 resolves qualified static functions by intention and checks both runtime references', () => {
  const kb = loadKnowledge()
  const names = ['combineLatest', 'forkJoin', 'zip', 'merge', 'concat']
  for (const name of names) {
    const key = 'rxjs:' + name
    const result = retrieve(kb, {query: key})
    assert.equal(result.status, 'candidate')
    const {rku, api, topology, legacyProfile} = result.candidates[0]
    assert.equal(rku.id, 'source.' + name)
    assert.equal(rku.semanticIdentity.externalTopology, 'N → 1')
    assert.equal(rku.semanticIdentity.familyId, 'COO')
    assert.deepEqual(api.map(a => a.id), [key])
    assert.equal(api[0].deprecation.status, ['zip','concat'].includes(name) ? 'not-deprecated' : 'overloads-only')
    assert.equal(rku.evidence.implementation.path, 'src/internal/observable/' + name + '.ts')
    assert.equal(rku.evidence.upstreamTest.path, 'spec/observables/' + name + '-spec.ts')
    assert.equal(rku.evidence.report, 'docs/SRC-04.md')
    assert.equal(rku.evidence.comparisonTest, 'test/static-coordination.test.ts')
    assert.equal(legacyProfile.operator, name)
    assert.equal(rku.evidence.profileStatus, 'name-only')
    for (const path of [rku.evidence.report, rku.evidence.runtimeTest, rku.evidence.comparisonTest]) {
      assert.ok(readFileSync(new URL('../' + path, import.meta.url), 'utf8').includes(name), path)
    }
    for (const ref of [rku.evidence.implementation, rku.evidence.upstreamTest, ...rku.evidence.dependencies]) {
      assert.match(ref.blob, /^[a-f0-9]{40}$/)
      assert.equal(ref.url, 'https://github.com/ReactiveX/rxjs/blob/7.8.2/' + ref.path)
    }
    assert.ok(rku.semanticIntentions.length >= 3 && rku.domainExamples.length && rku.semanticNeighbors.length)
    for (const {phrase} of rku.semanticIntentions) {
      assert.equal(retrieve(kb, {query: phrase}).candidates[0]?.rku.id, rku.id, phrase)
    }
    if (name === 'forkJoin') {
      assert.equal(retrieve(kb, {query: 'forkJoin'}).status, 'candidate')
      assert.equal(retrieve(kb, {query: 'rxjs/operators:forkJoin'}).status, 'no-match')
      assert.ok(topology.edges.some(e => e.relation === 'realizes' && e.to === 'COO.Join'))
      assert.ok(topology.edges.some(e => e.relation === 'hasTopology' && e.to === 'topology:Combination'))
    } else {
      assert.equal(rku.semanticIdentity.implementationId, null)
      assert.deepEqual(topology, {nodes: [], edges: []})
      assert.deepEqual(result.nameMatchedContext.topology, topology)
      const pipeable = retrieve(kb, {query: 'rxjs/operators:' + name}).candidates[0]
      assert.equal(pipeable.rku.id, 'operator.' + name)
      assert.notEqual(api[0].declarationRef, pipeable.api[0].declarationRef)
      assert.ok(pipeable.topology.nodes.some(n => n.api === 'pipeable-profile'))
      assert.ok(rku.semanticNeighbors.some(n => n.id === pipeable.rku.id))
      assert.ok(pipeable.rku.semanticNeighbors.some(n => n.id === rku.id))
    }
  }
})

test('SRC-04 prevents a bare name or result limit from silently choosing an import', () => {
  const kb = loadKnowledge()
  const fixed = {'coordination.inputSetPolicy': 'fixed-static-inputs'}
  const primary = {'coordination.inputSetPolicy': 'fixed-source-plus-arguments'}
  for (const query of ['combineLatest', 'zip', 'merge', 'concat']) {
    const broad = retrieve(kb, {query, limit: 1})
    assert.equal(broad.status, 'ambiguous')
    assert.equal(broad.candidateCount, 2)
    assert.equal(broad.truncated, true)
    assert.equal(retrieve(kb, {query, constraints: fixed}).candidates[0].rku.id, 'source.' + query)
    assert.equal(retrieve(kb, {query, constraints: primary}).candidates[0].rku.id, 'operator.' + query)
    assert.equal(retrieve(kb, {query: 'rxjs:' + query, constraints: primary}).status, 'no-compatible-candidate')
    assert.equal(retrieve(kb, {query: 'rxjs/operators:' + query, constraints: fixed}).status, 'no-compatible-candidate')
  }
  const broad = retrieve(kb, {query: 'coordinate fixed inputs', limit: 1})
  assert.equal(broad.candidateCount, 5)
  assert.equal(broad.status, 'ambiguous')
  assert.equal(broad.truncated, true)
})

test('SRC-04 differentiates trigger, memory, admission, empty completion and single arrays', () => {
  const kb = loadKnowledge()
  const fixed = {'coordination.inputSetPolicy': 'fixed-static-inputs'}
  for (const [name, trigger, retention, empty] of [
    ['combineLatest','any-input-next-after-readiness','latest-per-input','wait-for-all-without-output'],
    ['forkJoin','last-completion-if-all-valued','last-per-input','complete-without-output'],
    ['zip','next-completes-positional-tuple','fifo-per-input','complete-without-output'],
    ['merge','any-connected-input-next','no-payload-buffer','free-capacity-and-continue'],
    ['concat','active-input-next','no-payload-buffer','advance-to-next-input']
  ]) {
    const constraints = {...fixed, 'termination.errorPolicy':'propagate-and-teardown', 'coordination.triggerPolicy': trigger, 'coordination.valueRetention': retention,
      'coordination.emptyInputPolicy': empty, 'time.introducesScheduling': false, 'sharing.introducesSharing': false}
    const result = retrieve(kb, {query: '', constraints})
    assert.equal(result.status, 'constraint-match-within-corpus')
    assert.equal(result.candidates[0].rku.id, 'source.' + name)
  }
  const names = extra => retrieve(kb, {query: '', constraints: {...fixed, ...extra}}).candidates.map(c => c.rku.id)
  assert.deepEqual(names({'coordination.singleArrayRole':'input-list'}), ['source.combineLatest','source.forkJoin','source.onErrorResumeNext','source.race','source.zip'])
  assert.deepEqual(names({'coordination.singleArrayRole':'single-input'}), ['source.concat','source.merge'])
  assert.deepEqual(names({'coordination.valueRetention':'no-payload-buffer',
    'coordination.subscriptionPolicy':'argument-order-overlap-allowed'}), ['source.merge'])
  assert.deepEqual(names({'coordination.subscriptionPolicy':'one-at-a-time-in-argument-order'}), ['source.concat','source.onErrorResumeNext'])
  assert.deepEqual(names({'coordination.readinessPolicy':'all-inputs-valued-and-complete',
    'completion.knowledge':'missing-input-or-all-final-values'}), ['source.forkJoin'])
})

test('SRC-04 rejects borrowed implementation edges, wrong API policies and a pipeable spec', () => {
  const kb = loadKnowledge()
  const unit = kb.rkus.find(r => r.id === 'source.zip')
  unit.semanticIdentity.implementationId = 'implementation:zip'
  unit.evidence.topologyImplementation = 'implementation:zip'
  assert.throws(() => validateKnowledge(kb), /static coordination topology/)
  unit.semanticIdentity.implementationId = unit.evidence.topologyImplementation = null
  const values = unit.semanticVector.values
  values['coordination.inputSetPolicy'] = 'fixed-source-plus-arguments'
  assert.throws(() => validateKnowledge(kb), /static coordination strategy/)
  values['coordination.inputSetPolicy'] = 'fixed-static-inputs'
  unit.evidence.upstreamTest = kb.rkus.find(r => r.id === 'operator.zip').evidence.upstreamTest
  unit.evidence.upstreamTestReference = unit.evidence.upstreamTest.url
  assert.throws(() => validateKnowledge(kb), /source verification/)
})

const routingCases = [
  ['race', 'COO.Race', 'N → 1', 'static-routing', 'coordination.triggerPolicy', 'first-notification-then-winner-next'],
  ['partition', 'VAL.Select', '1 → 2', 'static-routing', 'lifetime.subscriptionScope', 'per-branch-subscription'],
  ['onErrorResumeNext', 'ERR.Resume', 'N → 1', 'static-errors', 'recovery.trigger', 'error-or-complete'],
  ['connectable', 'SHR.Connection', '1 → 1', 'connectable', 'sharing.activationPolicy', 'explicit-connect'],
  ['throwError', 'SRC.Error', '0 → 1', 'static-errors', 'source.productionPolicy', 'signal-error']
]

test('SRC-05 resolves the five root declarations, their scoped intentions and pinned evidence', () => {
  const kb = loadKnowledge()
  for (const [name, strategy, ports, suite] of routingCases) {
    const key = 'rxjs:' + name
    const result = retrieve(kb, {query: key})
    assert.equal(result.status, 'candidate')
    const {rku, api, topology, legacyProfile} = result.candidates[0]
    assert.equal(rku.id, 'source.' + name)
    assert.deepEqual(api.map(e => e.id), [key])
    const overloads = ['partition', 'throwError'].includes(name)
    assert.equal(api[0].deprecation.status, overloads ? 'overloads-only' : 'not-deprecated')
    assert.equal(rku.semanticIdentity.strategyId, strategy)
    assert.equal(rku.semanticIdentity.externalTopology, ports)
    assert.equal(rku.evidence.implementation.path, 'src/internal/observable/' + name + '.ts')
    assert.equal(rku.evidence.upstreamTest.path, 'spec/observables/' + name + '-spec.ts')
    assert.equal(rku.evidence.runtimeTest, 'test/' + suite + '.test.ts')
    assert.equal(rku.evidence.report, 'docs/SRC-05.md')
    for (const path of [rku.evidence.report, rku.evidence.runtimeTest]) {
      assert.ok(readFileSync(new URL('../' + path, import.meta.url), 'utf8').includes(name), path)
    }
    for (const ref of [rku.evidence.implementation, rku.evidence.upstreamTest, ...rku.evidence.dependencies]) {
      assert.match(ref.blob, /^[0-9a-f]{40}$/)
      assert.equal(ref.url, 'https://github.com/ReactiveX/rxjs/blob/7.8.2/' + ref.path)
    }
    const profile = ['race','partition','throwError'].includes(name)
    assert.equal(legacyProfile?.operator ?? null, profile ? name : null)
    assert.equal(rku.evidence.profileStatus, profile ? 'name-only' : 'missing-in-snapshot')
    if (name === 'connectable') {
      assert.ok(topology.edges.some(e => e.relation === 'realizes' && e.to === strategy))
      assert.ok(topology.edges.some(e => e.relation === 'hasTopology' && e.to === 'topology:Distribution'))
    } else {
      assert.deepEqual(topology, {nodes: [], edges: []})
      assert.deepEqual(result.nameMatchedContext.topology, topology)
    }
    assert.ok(rku.semanticIntentions.length >= 3 && rku.domainExamples.length > 0)
    for (const {phrase} of rku.semanticIntentions) {
      assert.equal(retrieve(kb, {query: phrase}).candidates[0]?.rku.id, rku.id, phrase)
    }
    for (const {neighborId, dimensionId} of rku.semanticDiscriminators.comparisons) {
      const peer = kb.rkus.find(r => r.id === neighborId)
      assert.ok(peer.semanticNeighbors.some(n => n.id === rku.id))
      assert.notEqual(rku.semanticVector.values[dimensionId], peer.semanticVector.values[dimensionId])
    }
  }
})

test('SRC-05 keeps both qualified routes even for the legacy continuation alias', () => {
  const kb = loadKnowledge()
  for (const query of ['race','partition','onErrorResumeNext']) {
    const root = 'source.' + query
    const operator = 'operator.' + (query === 'onErrorResumeNext' ? 'onErrorResumeNextWith' : query)
    const broad = retrieve(kb, {query, limit: 1})
    assert.equal(broad.status, 'ambiguous')
    assert.equal(broad.candidateCount, 2)
    assert.equal(broad.truncated, true)
    assert.deepEqual(broad.uncoveredApi, [])
    for (const [form, id] of [['static', root], ['pipeable', operator]]) {
      const resolved = retrieve(kb, {query, constraints: {'binding.callForm': form}})
      assert.equal(resolved.status, 'constraint-match-within-corpus')
      assert.equal(resolved.candidates[0].rku.id, id)
    }
    const legacy = retrieve(kb, {query: 'rxjs/operators:' + query})
    assert.equal(legacy.candidates[0].rku.id, operator)
    const {evidence, semanticDiscriminators} = legacy.candidates[0].rku
    assert.ok(evidence.validationNote.includes(root), query)
    assert.doesNotMatch(semanticDiscriminators.exclusionRule, /requires separate source-track review/)
    assert.notEqual(legacy.apiMatches[0].declarationRef, lookupApi(kb, query, 'rxjs')[0].declarationRef)
    assert.equal(retrieve(kb, {query: 'rxjs/operators:' + query, constraints: {'binding.callForm':'static'}}).status,
      'no-compatible-candidate')
  }
})

test('SRC-05 differentiates admission, routing, continuation, activation and failure by policy', () => {
  const kb = loadKnowledge()
  for (const [name, , , , dimension, value] of routingCases) {
    const constraints = {'binding.callForm':'static', [dimension]:value}
    const resolved = retrieve(kb, {query:'', constraints})
    assert.equal(resolved.status, 'constraint-match-within-corpus', name)
    assert.equal(resolved.candidates[0].rku.id, 'source.' + name)
    const incompatible = retrieve(kb, {query:'rxjs:' + name, constraints:{...constraints, 'time.introducesScheduling':true}})
    assert.equal(incompatible.status, 'no-compatible-candidate', name)
  }
  const values = name => retrieve(kb, {query:'rxjs:' + name}).candidates[0].rku.semanticVector.values
  assert.equal(values('race')['coordination.emptyInputPolicy'], 'complete-if-still-racing')
  assert.equal(values('partition')['sharing.introducesSharing'], false)
  assert.equal(values('connectable')['sharing.zeroConsumerPolicy'], 'keep-active-until-explicit-disconnect')
  assert.equal(values('connectable')['sharing.errorResetPolicy'], 'reset')
  assert.equal(values('onErrorResumeNext')['cancellation.policy'], 'detach-with-teardown-advance-caveat')
  assert.equal(values('throwError')['value.emissionPolicy'], 'no-next')
  assert.equal(values('throwError')['completion.origin'], 'notApplicable')
})

test('SRC-05 rejects borrowed pipeable evidence, fictitious split topology and incorrect call forms', () => {
  for (const [name, mutate, expected] of [
    ['race', r => { r.semanticIdentity.implementationId = r.evidence.topologyImplementation = 'implementation:race' }, /topology/],
    ['partition', r => { r.semanticIdentity.topologyIds = ['topology:Distribution'] }, /topology/],
    ['connectable', r => { r.evidence.profileStatus = 'name-only' }, /strategy/],
    ['onErrorResumeNext', r => { r.semanticVector.values['binding.callForm'] = 'pipeable' }, /call form/],
    ['throwError', r => { r.evidence.upstreamTest.path = 'spec/operators/throwIfEmpty-spec.ts' }, /verification/]
  ]) {
    const kb = loadKnowledge()
    mutate(kb.rkus.find(r => r.id === 'source.' + name))
    assert.throws(() => validateKnowledge(kb), expected)
  }
})

const boundaryCases = [
  ['rxjs/ajax:ajax', 'request-xhr', 'load-below-400', 'ajax/ajax', 'dom/ajax', 'ajax'],
  ['rxjs/fetch:fromFetch', 'request-fetch', 'fulfilled-response-at-headers', 'observable/dom/fetch', 'dom/fetch', 'from-fetch'],
  ['rxjs/webSocket:webSocket', 'open-shared-socket', 'decoded-incoming-messages', 'observable/dom/webSocket', 'dom/webSocket', 'web-socket'],
  ['rxjs:empty', 'complete-without-values', 'notApplicable', 'observable/empty', 'empty', 'silent-sources'],
  ['rxjs:never', 'stay-open-silently', 'notApplicable', 'observable/never', 'never', 'silent-sources']
]

test('SRC-06 resolves real package exports, scoped intentions and evidence without fabricating graph edges', () => {
  const kb = loadKnowledge()
  for (const [key, production, response, impl, spec, suite] of boundaryCases) {
    const [entryPoint, name] = key.split(':')
    const result = retrieve(kb, {query:key})
    assert.equal(result.status, 'candidate', key)
    const {rku, api, topology, legacyProfile} = result.candidates[0]
    assert.deepEqual(api.map(a => a.id), [key])
    assert.equal(api[0].declarationKind, name === 'ajax' ? 'callable-const' : 'function')
    assert.equal(api[0].deprecation.status, entryPoint === 'rxjs' ? 'deprecated-in-7.8.2' : 'not-deprecated')
    assert.equal(rku.id, 'source.' + name)
    assert.equal(rku.semanticIdentity.externalTopology, '0 → 1')
    assert.equal(rku.semanticIdentity.implementationId, null)
    assert.deepEqual(topology, {nodes:[], edges:[]})
    assert.equal(rku.evidence.topologyStatus, 'missing-in-snapshot')
    const profiled = name === 'ajax' || name === 'empty'
    assert.equal(legacyProfile?.operator ?? null, profiled ? name : null)
    assert.equal(rku.evidence.profileStatus, profiled ? 'name-only' : 'missing-in-snapshot')
    assert.equal(rku.evidence.implementation.path, 'src/internal/' + impl + '.ts')
    assert.equal(rku.evidence.upstreamTest.path, 'spec/observables/' + spec + '-spec.ts')
    assert.equal(rku.evidence.runtimeTest, 'test/' + suite + '.test.ts')
    assert.equal(rku.evidence.report, 'docs/SRC-06.md')
    for (const path of [rku.evidence.report, rku.evidence.runtimeTest]) {
      assert.ok(readFileSync(new URL('../' + path, import.meta.url), 'utf8').includes(name), path)
    }
    const entry = kb.manifest.apiSources.find(ref => ref.path === api[0].exportSource)
    assert.ok(entry && rku.evidence.dependencies.some(ref => ref.blob === entry.blob))
    for (const ref of [rku.evidence.implementation, rku.evidence.upstreamTest, ...rku.evidence.dependencies]) {
      assert.equal(ref.url, 'https://github.com/ReactiveX/rxjs/blob/7.8.2/' + ref.path)
      assert.match(ref.blob, /^[0-9a-f]{40}$/)
    }
    assert.equal(retrieve(kb, {query:name}).candidates[0].rku.id, rku.id)
    assert.equal(retrieve(kb, {query:'rxjs/operators:' + name}).status, 'no-match')
    if (entryPoint !== 'rxjs') assert.equal(retrieve(kb, {query:'rxjs:' + name}).status, 'no-match')
    assert.ok(rku.semanticIntentions.length >= 3 && rku.domainExamples.length && rku.semanticNeighbors.length)
    for (const {phrase} of rku.semanticIntentions) {
      assert.equal(retrieve(kb, {query:phrase}).candidates[0]?.rku.id, rku.id, phrase)
    }
    const constraints = {'binding.callForm':'static','source.productionPolicy':production, 'source.responsePolicy':response}
    const selected = retrieve(kb, {query:'', constraints})
    assert.equal(selected.status, 'constraint-match-within-corpus')
    assert.equal(selected.candidates[0].rku.id, rku.id)
    assert.equal(retrieve(kb, {query:key, constraints:{'source.productionPolicy':'adapt-input'}}).status, 'no-compatible-candidate')
    for (const {neighborId, dimensionId} of rku.semanticDiscriminators.comparisons) {
      const other = kb.rkus.find(r => r.id === neighborId)
      assert.ok(other.semanticNeighbors.some(n => n.id === rku.id))
      assert.notEqual(rku.semanticVector.values[dimensionId], other.semanticVector.values[dimensionId])
    }
  }
})

test('SRC-06 response boundaries distinguish XHR status, fetch headers and live incoming messages', () => {
  const kb = loadKnowledge()
  const broad = retrieve(kb, {query:'make an HTTP request', limit:1})
  assert.equal(broad.status, 'ambiguous')
  assert.equal(broad.candidateCount, 2)
  assert.ok(broad.truncated)
  for (const [id, adapter, policy, cancellation, shared] of [
    ['source.ajax','xhr','load-below-400','abort-unfinished-xhr',false],
    ['source.fromFetch','fetch','fulfilled-response-at-headers','abort-pending-fetch',false],
    ['source.webSocket','web-socket','decoded-incoming-messages','close-socket-on-last',true]
  ]) {
    const constraints = {'source.adapterKind':adapter,'source.responsePolicy':policy,
      'cancellation.policy':cancellation,'sharing.introducesSharing':shared,'time.introducesScheduling':false}
    const match = retrieve(kb, {query:'', constraints})
    assert.equal(match.status, 'constraint-match-within-corpus')
    assert.equal(match.candidates[0].rku.id, id)
    assert.equal(retrieve(kb, {query:'', constraints:{...constraints,'sharing.introducesSharing':!shared}}).candidateCount, 0)
  }
  const socket = retrieve(kb, {query:'webSocket'}).candidates[0].rku.semanticVector.values
  assert.equal(socket['sharing.replayPolicy'], 'none-introduced')
  assert.equal(socket['sharing.activationPolicy'], 'first-subscriber')
  assert.equal(socket['sharing.zeroConsumerPolicy'], 'reset-and-disconnect')
})

test('SRC-06 distinguishes completion, silence and failure, including case-sensitive constant names', () => {
  const kb = loadKnowledge()
  const silent = retrieve(kb, {query:'start a silent sequence'})
  assert.equal(silent.status, 'ambiguous')
  assert.deepEqual(silent.candidates.map(c => c.rku.id), ['source.EMPTY','source.NEVER','source.empty','source.never'])
  for (const name of ['empty','never']) {
    const key = 'rxjs:' + name
    const constant = 'rxjs:' + name.toUpperCase()
    const factory = retrieve(kb, {query:key}).candidates[0]
    assert.deepEqual(factory.rku.semanticIdentity.apiIds, [key])
    const uppercase = retrieve(kb, {query:constant})
    assert.equal(uppercase.apiMatches[0].id, constant)
    assert.notEqual(uppercase.apiMatches[0].declarationRef, factory.api[0].declarationRef)
    assert.ok(uppercase.candidates.every(c => c.rku.id !== factory.rku.id))
    assert.ok(!retrieve(kb, {query:'never save an empty address'}).candidates.some(c => c.rku.id === factory.rku.id))
  }
  for (const [name, completion, error] of [
    ['empty','complete-without-values','no-intrinsic-error'],
    ['never','no-natural-completion','no-intrinsic-error'],
    ['throwError','no-natural-completion','produce-factory-error']
  ]) {
    const constraints = {'binding.callForm':'static','value.emissionPolicy':'no-next',
      'termination.completionPolicy':completion,'termination.errorPolicy':error}
    const match = retrieve(kb, {query:'', constraints})
    assert.equal(match.status, 'constraint-match-within-corpus')
    assert.equal(match.candidates[0].rku.id, 'source.' + name)
  }
  const never = retrieve(kb, {query:'never'}).candidates[0].rku
  assert.equal(never.semanticDiscriminators.verificationReference, never.evidence.runtimeTest)
})

test('SRC-06 rejects wrong export evidence, transport policies, fabricated graph and unrelated upstream specs', () => {
  for (const [name, change, message] of [
    ['ajax', r => { r.evidence.dependencies = [] }, /entry point evidence/],
    ['fromFetch', r => { r.semanticVector.values['source.responsePolicy'] = 'load-below-400' }, /source strategy/],
    ['webSocket', r => { r.semanticIdentity.apiIds = ['rxjs/webSocket:WebSocketSubject'] }, /source strategy/],
    ['empty', r => { r.semanticIdentity.implementationId = 'implementation:empty' }, /source topology/],
    ['never', r => { r.evidence.upstreamTest.path = 'spec/observables/empty-spec.ts' }, /verification/]
  ]) {
    const kb = loadKnowledge()
    change(kb.rkus.find(r => r.id === 'source.' + name))
    assert.throws(() => validateKnowledge(kb), message)
  }
})

test('SRC-07 resolves all three qualified declarations without inventing exact function aliases', () => {
  const kb = loadKnowledge()
  for (const [name, strategy, policy, spec, form] of [
    ['pairs','ObjectEntries','snapshot-object-entries','pairs','static'],
    ['EMPTY','EmptyConstant','complete-without-values','empty','constant'],
    ['NEVER','NeverConstant','stay-open-silently','never','constant']
  ]) {
    const binding = 'rxjs:' + name
    const result = retrieve(kb, {query:binding})
    assert.equal(result.status, 'candidate', binding)
    const {rku, api, topology, legacyProfile} = result.candidates[0]
    assert.equal(rku.id, 'source.' + name)
    assert.deepEqual(api.map(e => e.id), [binding])
    assert.equal(api[0].kind, form === 'constant' ? 'constant' : 'function')
    assert.equal(api[0].declarationKind, form === 'constant' ? 'const' : 'function')
    assert.equal(api[0].deprecation.status, form === 'constant' ? 'not-deprecated' : 'deprecated-in-7.8.2')
    assert.equal(api[0].canonicalRkuId, undefined)
    assert.equal(rku.semanticIdentity.strategyId, 'SRC.' + strategy)
    assert.equal(rku.semanticIdentity.externalTopology, '0 → 1')
    assert.equal(rku.semanticIdentity.implementationId, null)
    assert.deepEqual(topology, {nodes:[], edges:[]})
    assert.equal(legacyProfile, null)
    assert.equal(rku.evidence.upstreamTest.path, 'spec/observables/' + spec + '-spec.ts')
    assert.equal(rku.evidence.report, 'docs/SRC-07.md')
    assert.equal(rku.evidence.runtimeTest, 'test/compatibility-sources.test.ts')
    const root = kb.manifest.apiSources.find(ref => ref.path === 'src/index.ts')
    assert.ok(rku.evidence.dependencies.some(ref => ref.blob === root.blob && ref.path === root.path))
    assert.equal(retrieve(kb, {query:name}).candidates[0].rku.id, rku.id)
    assert.equal(retrieve(kb, {query:'rxjs/operators:' + name}).status, 'no-match')
    assert.equal(retrieve(kb, {query:binding,constraints:{'binding.callForm':form === 'static' ? 'constant' : 'static'}}).status, 'no-compatible-candidate')
    assert.equal(retrieve(kb, {query:'',constraints:{'binding.callForm':form,'source.productionPolicy':policy}}).candidates[0].rku.id,rku.id)
    for (const {phrase} of rku.semanticIntentions) {
      assert.equal(retrieve(kb, {query:phrase}).candidates[0]?.rku.id, rku.id, phrase)
    }
    for (const {neighborId,dimensionId} of rku.semanticDiscriminators.comparisons) {
      const other = kb.rkus.find(r => r.id === neighborId)
      assert.ok(other.semanticNeighbors.some(n => n.id === rku.id))
      assert.notEqual(other.semanticVector.values[dimensionId], rku.semanticVector.values[dimensionId])
    }
  }
})

test('SRC-07 broad silence remains ambiguous while binding form and completion discriminate', () => {
  const kb = loadKnowledge()
  for (const [name, policy] of [['EMPTY','complete-without-values'],['NEVER','stay-open-silently']]) {
    const production = {'source.productionPolicy':policy}
    const broad = retrieve(kb, {query:'',constraints:production})
    assert.equal(broad.status, 'ambiguous')
    assert.deepEqual(broad.candidates.map(c => c.rku.id), ['source.'+name,'source.'+name.toLowerCase()])
    for (const [binding, form] of [[name,'constant'],[name.toLowerCase(),'static']]) {
      const match = retrieve(kb,{query:'',constraints:{...production,'binding.callForm':form}})
      assert.equal(match.status,'constraint-match-within-corpus')
      assert.equal(match.candidates[0].rku.id,'source.'+binding)
    }
  }
  assert.equal(retrieve(kb, {query:'never save an empty address'}).candidateCount,0)
  const pair = retrieve(kb,{query:'pairs'}).candidates[0].rku
  assert.equal(pair.semanticVector.values['value.emissionPolicy'],'per-captured-entry')
  assert.equal(pair.semanticVector.values['state.memoryPolicy'],'captured-entry-array-and-cursor')
  assert.equal(pair.semanticVector.values['termination.completionPolicy'],'entries-exhausted')
})

test('SRC-07 rejects invented binding forms, missing root export evidence and wrong strategy', () => {
  for (const [name,change,error] of [
    ['EMPTY', (r) => { r.semanticVector.values['binding.callForm'] = 'static' }, /Invalid call form/],
    ['NEVER', (r) => { r.semanticIdentity.strategyId = 'SRC.Never' }, /source strategy/],
    ['pairs', (r) => { r.evidence.dependencies = [] }, /entry point evidence/],
    ['pairs', (r) => { r.semanticVector.values['source.productionPolicy'] = 'adapt-input' }, /source strategy/]
  ]) {
    const kb = loadKnowledge()
    change(kb.rkus.find(r => r.id === 'source.'+name))
    assert.throws(() => validateKnowledge(kb),error)
  }
})
