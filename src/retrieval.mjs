export function lookupApi(kb,name,entryPoint){
 return kb.apiIndex.entries.filter(e=>e.name===name&&(!entryPoint||e.entryPoint===entryPoint));
}

function normalize(value){
 return value.toLowerCase().normalize("NFKC").replace(/[^\p{L}\p{N}]+/gu," ").split(" ").filter(x=>x&&!["a","an","the"].includes(x)).join(" ");
}

function lexicalMatches(record,query){
 const q=` ${normalize(query)} `;
 // Common words in ordinary prose are insufficient evidence for a source.
 const name=record.semanticIdentity.operator;
 const names = ['of', 'from', 'using', 'empty', 'never', 'EMPTY', 'NEVER'].includes(name) ? [] : [name];
 const phrases=[...names,record.semanticIdentity.canonicalIntention,...record.semanticVocabulary.flatMap(x=>x.terms),...record.semanticIntentions.map(x=>x.phrase),...record.domainExamples.map(x=>x.businessIntention)];
 return [...new Set(phrases.map(normalize).filter(p=>p&&q.includes(` ${p} `)))].sort();
}

export function expandTopology(kb,implementationId){
 const node=kb.graph.nodes.find(n=>n.id===implementationId);
 if(!node)return {nodes:[],edges:[]};
 const first=kb.graph.edges.filter(e=>e.from===implementationId||e.to===implementationId);
 const strategies=new Set(first.filter(e=>e.from===implementationId&&["realizes","participatesIn"].includes(e.relation)).map(e=>e.to));
 const edges=[...first,...kb.graph.edges.filter(e=>e.relation==="contains"&&strategies.has(e.to))];
 const ids=new Set([implementationId,...edges.flatMap(e=>[e.from,e.to])]);
 return {nodes:kb.graph.nodes.filter(n=>ids.has(n.id)),edges};
}

function validateRequest(kb,request){
 if(!request||typeof request!=="object"||Array.isArray(request))throw Error("Expected a request object");
 for(const key of Object.keys(request))if(!["query","constraints","limit"].includes(key))throw Error(`Unknown request key: ${key}`);
 if(typeof request.query!=="string"||request.query.length>2000)throw Error("query must be a string of at most 2000 characters");
 const constraints=request.constraints===undefined?{}:request.constraints;
 if(!constraints||typeof constraints!=="object"||Array.isArray(constraints))throw Error("constraints must be an object");
 for(const [id,value] of Object.entries(constraints)){
  if(!Object.hasOwn(kb.registry.dimensions,id)||!kb.registry.dimensions[id].values.includes(value))throw Error(`Unknown or invalid constraint: ${id}`);
 }
 const limit=request.limit===undefined?6:request.limit;
 if(!Number.isInteger(limit)||limit<1||limit>20)throw Error("limit must be an integer between 1 and 20");
 if(!request.query.trim()&&!Object.keys(constraints).length)throw Error("Provide a query or structured constraints");
 return {query:request.query.trim(),constraints,limit};
}

export function retrieve(kb,request){
 const {query,constraints,limit}=validateRequest(kb,request);
 const requested=Object.entries(constraints);
 const qualified=/^(rxjs(?:\/[A-Za-z]+)?):([A-Za-z_$][\w$]*)$/.exec(query);
 const apiMatches=qualified?lookupApi(kb,qualified[2],qualified[1]):lookupApi(kb,query);
 const exactScope=Boolean(qualified)||apiMatches.length>0;
 const matchesBinding=(r,e)=>r.semanticIdentity.apiIds.includes(e.id)||e.canonicalRkuId===r.id;
 const pool=kb.rkus.filter(r=>!exactScope||apiMatches.some(e=>matchesBinding(r,e)));
 const discovered=pool.map(rku=>({rku,matchedPhrases:lexicalMatches(rku,query)})).filter(c=>exactScope||requested.length||c.matchedPhrases.length);
 const eligible=discovered.filter(c=>requested.every(([id,value])=>Object.hasOwn(c.rku.semanticVector.values,id)&&c.rku.semanticVector.values[id]===value));
 // Prefer a full intention over a single incidental cue when the hit counts tie.
 const phrase = normalize(query);
 eligible.sort((a,b) =>
   b.matchedPhrases.length - a.matchedPhrases.length ||
   Number(b.matchedPhrases.includes(phrase)) - Number(a.matchedPhrases.includes(phrase)) ||
   (a.rku.id < b.rku.id ? -1 : a.rku.id > b.rku.id ? 1 : 0)
 );
 const candidates=eligible.slice(0,limit).map(c=>({...c,api:kb.apiIndex.entries.filter(e=>c.rku.semanticIdentity.apiIds.includes(e.id)),legacyProfile:kb.profiles.find(p=>p.operator===c.rku.semanticIdentity.operator)??null,topology:expandTopology(kb,c.rku.semanticIdentity.implementationId),matchedConstraints:Object.fromEntries(requested)}));
 const uncoveredApi=apiMatches.filter(e=>!pool.some(r=>matchesBinding(r,e)));
 const status=eligible.length>1||(!qualified&&eligible.length>0&&uncoveredApi.length>0)?"ambiguous":eligible.length===1?(requested.length?"constraint-match-within-corpus":"candidate"):(uncoveredApi.length?(requested.length?"unresolved-api-only":"api-only"):discovered.length&&requested.length?"no-compatible-candidate":"no-match");
 const matchedName=apiMatches.length?apiMatches[0].name:null;
 // Same spelling does not make the pipeable graph node a root implementation.
 const contextId = qualified && pool.length === 1
   ? pool[0].semanticIdentity.implementationId : 'implementation:' + matchedName;
 return {schemaVersion:"0.1.0",rxjsVersion:kb.apiIndex.rxjsVersion,query,constraints,status,candidateCount:eligible.length,truncated:eligible.length>limit,apiMatches,uncoveredApi,candidates,nameMatchedContext:matchedName?{warning:"Name-only legacy/graph match is contextual evidence, not a verified mapping to a declaration. In particular, same-name entry-point exports may differ.",profile:kb.profiles.find(p=>p.operator===matchedName)??null,topology:expandTopology(kb,contextId)}:null,coverage:{apiExportBindings:kb.apiIndex.entries.length,curatedRecords:kb.rkus.length,legacyProfiles:kb.profiles.length,graphNodes:kb.graph.nodes.length,graphEdges:kb.graph.edges.length,apiDocumentationReconciled:kb.apiIndex.documentationReconciled},provenance:{template:kb.manifest.template,profiles:kb.manifest.profiles,topology:kb.manifest.topology,apiSources:kb.manifest.apiSources},caution:"Lexical matches are discovery cues, not probabilities or interpreted requirements. Negation and business context are not inferred. Structured constraints are compared against curated scoped variants only; a match is not proof or a unique global operator selection. API-only and legacy records do not imply complete semantic coverage."};
}

// Source-track IDs include creation, coordination, independent views and shared execution.
// The qualified API distinguishes a static function from a legacy pipeable.
function validateSource(kb, record, ids, assert) {
 const { semanticIdentity: s, semanticVector: { values }, evidence } = record;
 const [apiId] = s.apiIds;
 // Transport adapters live in separate public entry points.
 const binding = kb.apiIndex.entries.find(entry => entry.id === apiId);
 const staticBinding = kb.registry.staticCombinators[apiId];
 const helper = kb.registry.staticHelpers[apiId];
 const target = staticBinding ?? helper ?? kb.registry.sourceStrategies[s.strategyId];
 const impl = 'implementation:' + s.operator;
 const node = kb.graph.nodes.find(n => n.id === impl);
 assert(record.id === 'source.' + s.operator && target && binding?.kind === (target.bindingKind ?? 'function') &&
   binding.sourcePath === evidence.implementation.path &&
   s.apiIds.length === 1 && binding.name === s.operator &&
   apiId === binding.entryPoint + ':' + s.operator,
   'Invalid source strategy or binding: ' + record.id);
 if (binding.kind === 'constant') {
   assert(binding.declarationKind === 'const' && binding.deprecation?.status === 'not-deprecated' &&
     values['binding.callForm'] === 'constant', 'Invalid source constant binding: ' + record.id);
 }
 if (binding.entryPoint !== 'rxjs' || evidence.report === 'docs/SRC-07.md') {
   const path = binding.entryPoint === 'rxjs' ? 'src/index.ts' : 'src/' + binding.entryPoint.slice('rxjs/'.length) + '/index.ts';
   const pinned = kb.manifest.apiSources.find(ref => ref.path === path);
   assert(binding.exportSource === path && pinned?.ref === record.rxjsVersion &&
     evidence.dependencies?.some(ref => ref.path === path && ref.blob === pinned.blob && ref.url === pinned.url),
     'Invalid package entry point evidence: ' + record.id);
 }
 assert(/^docs\/SRC-\d{2}\.md$/.test(evidence.report) &&
   /^test\/[a-z-]+\.test\.ts$/.test(evidence.runtimeTest) &&
   evidence.upstreamTest?.ref === record.rxjsVersion &&
   evidence.upstreamTest.path === target.upstreamSpec &&
   evidence.upstreamTest.url === 'https://github.com/ReactiveX/rxjs/blob/' + record.rxjsVersion + '/' + target.upstreamSpec &&
   evidence.implementation.ref === record.rxjsVersion &&
   evidence.implementation.url === 'https://github.com/ReactiveX/rxjs/blob/' + record.rxjsVersion + '/' + binding.sourcePath &&
   evidence.upstreamTestReference === evidence.upstreamTest.url,
   'Invalid source verification references: ' + record.id);

 if (staticBinding || helper) {
   const profile = kb.profiles.some(p => p.operator === s.operator);
   assert(s.strategyId === target.strategyId &&
     values['source.productionPolicy'] === 'notApplicable' &&
     evidence.profileStatus === (profile ? 'name-only' : 'missing-in-snapshot') &&
     kb.graph.edges.some(e => e.from === s.familyId && e.relation === 'contains' && e.to === s.strategyId),
     'Invalid static binding strategy: ' + record.id);

   if (staticBinding) {
     assert(values['coordination.inputSetPolicy'] === 'fixed-static-inputs' &&
       values['coordination.apiParameterization'] === target.parameterization &&
       (evidence.report !== 'docs/SRC-04.md' || /^test\/[a-z-]+\.test\.ts$/.test(evidence.comparisonTest)),
       'Invalid static coordination strategy: ' + record.id);
   }
   // A pair of independently filtered views has no exact split node in the snapshot.
   const topologies = helper?.topologyIds ?? ['topology:Combination'];
   const kind = helper ? 'static-helper' : 'static-combinator';
   const mapped = node?.api === kind;
   assert(s.externalTopology === (helper?.externalTopology ?? 'N → 1') &&
     s.topologyIds.length === topologies.length &&
     topologies.every((id, i) => s.topologyIds[i] === id && ids.has(id)) &&
     s.implementationId === (mapped ? impl : null) &&
     evidence.topologyStatus === (mapped ? kind : 'pipeable-only') &&
     (mapped ? kb.graph.edges.some(e => e.from === impl && e.relation === 'realizes' && e.to === s.strategyId)
             : node?.api === 'pipeable-profile' && node.imports?.includes('rxjs/operators')),
     'Invalid static coordination topology: ' + record.id);
   return;
 }
 assert(s.familyId === 'SRC' && target.apiId === apiId &&
   target.productionPolicy === values['source.productionPolicy'] &&
   (target.adapterKind === undefined || target.adapterKind === values['source.adapterKind']) &&
   (target.responsePolicy ?? 'not-classified') === values['source.responsePolicy'],
   'Invalid source strategy or binding: ' + record.id);
 assert(s.externalTopology === '0 → 1' && s.topologyIds.length === 1 &&
   s.topologyIds[0] === 'topology:Production' && ids.has('topology:Production') &&
   s.implementationId === (node ? impl : null) &&
   evidence.topologyStatus === (node ? 'production-only' : 'missing-in-snapshot'),
   'Invalid source topology or provenance: ' + record.id);
}

export function validateKnowledge(kb){
 const assert=(condition,message)=>{if(!condition)throw Error(message);};
 assert(kb.apiIndex.rxjsVersion==="7.8.2"&&kb.graph.rxjsVersion==="7.8.2","Version mismatch");
 const unique=(list,label)=>assert(new Set(list).size===list.length,`Duplicate ${label}`);
 unique(kb.apiIndex.entries.map(e=>e.id),"API bindings");
 unique(kb.rkus.map(r=>r.id),"RKU IDs");
 unique(kb.rkus.flatMap(r=>r.semanticIdentity.apiIds),"canonical API mappings");
 unique(kb.graph.nodes.map(n=>n.id),"graph IDs");
 const ids=new Set(kb.graph.nodes.map(n=>n.id)),apiIds=new Set(kb.apiIndex.entries.map(e=>e.id)),rkuIds=new Set(kb.rkus.map(r=>r.id));
 for(const edge of kb.graph.edges)assert(ids.has(edge.from)&&ids.has(edge.to),"Dangling graph edge");
 for(const e of kb.apiIndex.entries.filter(e=>e.canonicalRkuId!==undefined)){
  const target=kb.rkus.find(r=>r.id===e.canonicalRkuId);
  assert(target&&e.aliasOf===target.semanticIdentity.operator,"Invalid canonical alias target: "+e.id);
  assert(!kb.rkus.some(r=>r.semanticIdentity.apiIds.includes(e.id)),"Alias must not duplicate canonical mapping: "+e.id);
  assert(target.evidence.apiAliases?.some(a=>a.name===e.name&&a.canonicalRkuId===target.id&&a.relationship==="same-function-reference"&&a.apiIds.includes(e.id)&&a.implementation.blob===e.aliasEvidence?.blob),"Missing alias identity evidence: "+e.id);
 }
 for(const r of kb.rkus)for(const a of r.evidence.apiAliases??[])for(const id of a.apiIds)assert(kb.apiIndex.entries.some(e=>e.id===id&&e.canonicalRkuId===r.id),"Missing reciprocal API alias mapping: "+id);
 for(const r of kb.rkus){
  assert(r.rxjsVersion==="7.8.2"&&r.dimensionRegistryVersion===kb.registry.schemaVersion&&r.semanticVector.registryVersion===kb.registry.schemaVersion,`Version mismatch: ${r.id}`);
  for(const part of ["semanticIdentity","semanticVocabulary","semanticIntentions","domainExamples","semanticVector","semanticNeighbors","semanticDiscriminators"])assert(r[part]!==undefined,`Missing ${part}: ${r.id}`);
  assert(r.semanticIdentity.apiIds.length&&r.semanticIdentity.apiIds.every(id=>apiIds.has(id)),`Missing API mapping: ${r.id}`);
  const source = r.id.startsWith('source.');
  const constant = source && kb.apiIndex.entries.some(e => e.id === r.semanticIdentity.apiIds[0] && e.kind === 'constant');
  assert(r.semanticVector.values['binding.callForm'] === (source ? (constant ? 'constant' : 'static') : 'pipeable'), 'Invalid call form: ' + r.id);
  if (source) {
   validateSource(kb, r, ids, assert);
  } else {
   assert(r.semanticVector.values['source.productionPolicy'] === 'notApplicable', 'Source policy on pipeable: ' + r.id);
   assert(ids.has(r.semanticIdentity.implementationId)&&ids.has(r.semanticIdentity.strategyId)&&ids.has(r.semanticIdentity.familyId),`Missing graph identity: ${r.id}`);
   assert(kb.graph.edges.some(e=>e.from===r.semanticIdentity.implementationId&&e.relation==="realizes"&&e.to===r.semanticIdentity.strategyId),`Missing strategy link: ${r.id}`);
   assert(kb.graph.edges.some(e=>e.from===r.semanticIdentity.familyId&&e.relation==="contains"&&e.to===r.semanticIdentity.strategyId),`Missing family-strategy link: ${r.id}`);
  }
  const profile=kb.profiles.find(p=>p.operator===r.semanticIdentity.operator);
  if(profile)assert(r.evidence.profileOperator===r.semanticIdentity.operator&&r.evidence.profileStatus!=="missing-in-snapshot",`Incorrect profile evidence: ${r.id}`);
  else assert(r.evidence.profileOperator===null&&r.evidence.profileStatus==="missing-in-snapshot",`Unacknowledged missing profile: ${r.id}`);
  assert(r.evidence.topologyImplementation===r.semanticIdentity.implementationId,`Incorrect topology provenance: ${r.id}`);
  if (r.semanticIdentity.implementationId !== null) for(const id of r.semanticIdentity.topologyIds)assert(ids.has(id)&&kb.graph.edges.some(e=>e.from===r.semanticIdentity.implementationId&&e.relation==="hasTopology"&&e.to===id),`Missing topology link: ${r.id}`);
  for(const [id,definition] of Object.entries(kb.registry.dimensions))assert(Object.hasOwn(r.semanticVector.values,id)&&definition.values.includes(r.semanticVector.values[id]),`Invalid ${id}: ${r.id}`);
  assert(Object.keys(r.semanticVector.values).length===Object.keys(kb.registry.dimensions).length,`Extra dimensions: ${r.id}`);
  for(const neighbor of r.semanticNeighbors)assert(rkuIds.has(neighbor.id),`Unknown neighbor: ${r.id}`);
  for(const cmp of r.semanticDiscriminators.comparisons){
   assert(r.semanticNeighbors.some(n=>n.id===cmp.neighborId),`Unknown discriminator neighbor: ${r.id}`);
   assert(Object.hasOwn(kb.registry.dimensions,cmp.dimensionId),`Unknown discriminator dimension: ${r.id}`);
  }
 }
 return {apiExportBindings:kb.apiIndex.entries.length,declarationReferences:new Set(kb.apiIndex.entries.map(e=>e.declarationRef)).size,curatedRecords:kb.rkus.length,legacyProfiles:kb.profiles.length,graphNodes:kb.graph.nodes.length,graphEdges:kb.graph.edges.length};
}
