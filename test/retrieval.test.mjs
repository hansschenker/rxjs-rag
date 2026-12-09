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
  const passes = runSuite(loadKnowledge());
  if (passes.length < 25) throw Error('Unexpected test count');
});
