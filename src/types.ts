export type DimensionValue = boolean | number | string;
export type RetrievalRequest = {
  query: string;
  constraints?: Readonly<Record<string, DimensionValue>>;
  limit?: number;
};
export type ApiBinding = {
  id: string;
  name: string;
  entryPoint: string;
  sourcePath: string;
  declaredName: string;
  declarationKind?: 'function' | 'callable-const' | 'const';
  declarationRef: string;
  kind: string;
  exportSource: string;
  deprecation?: { status: string; detail?: string };
  aliasOf?: string;
  canonicalRkuId?: string;
  aliasEvidence?: SourceRef;
};
export type SourceRef = { repository: string; ref: string; path: string; blob: string; url: string };
export type GraphNode = { id: string; name: string; kind: string } & Record<string, unknown>;
export type GraphEdge = { from: string; to: string; relation: string } & Record<string, unknown>;
export type TopologyContext = { nodes: GraphNode[]; edges: GraphEdge[] };
export type LegacyProfile = { operator: string; coordinates: number[]; actions: Record<string, string> };
export type RKU = {
  id: string;
  rxjsVersion: string;
  schemaVersion: string;
  dimensionRegistryVersion: string;
  validationStatus: string;
  scope: string;
  template: SourceRef;
  semanticIdentity: {
    operator: string; externalTopology: string; topologyIds: string[];
    familyId: string; strategyId: string; localBehaviorVariant: string;
    fundamentalConcept: string; canonicalIntention: string; behavioralDefinition: string;
    parameterization: string; apiIds: string[]; implementationId: string | null;
  };
  semanticVocabulary: { cluster: string; terms: string[]; meaning: string }[];
  semanticIntentions: { id: string; phrase: string; qualification: string }[];
  domainExamples: { domain: string; businessIntention: string; incoming: string; expected: string }[];
  semanticVector: { values: Record<string, DimensionValue>; qualification: string; registryVersion: string };
  semanticNeighbors: { id: string; relationship: string; sharedBehavior: string }[];
  semanticDiscriminators: {
    comparisons: { neighborId: string; selectWhen: string; selectAlternativeWhen: string; dimensionId: string }[];
    positiveSelectionRule: string; exclusionRule: string; ambiguityRule: string; verificationReference: string;
  };
  evidence: { implementation: SourceRef; report?: string; runtimeTest?: string; comparisonTest?: string; upstreamTestReference: string; profileOperator: string | null; profileStatus?: 'missing-in-snapshot' | 'name-only'; upstreamTest?: SourceRef; topologyImplementation: string | null; topologyStatus?: 'production-only' | 'missing-in-snapshot' | 'static-combinator' | 'static-helper' | 'pipeable-only'; dependencies?: SourceRef[]; validationNote: string; apiAliases?: { name: string; apiIds: string[]; canonicalRkuId: string; relationship: 'same-function-reference'; implementation: SourceRef; canonicalUpstreamTest: SourceRef; qualification: string }[]; relatedImplementation?: SourceRef };
};
export type Knowledge = {
  apiIndex: { rxjsVersion: string; schemaVersion: string; documentationReconciled: boolean; entries: ApiBinding[] };
  registry: {
    schemaVersion: string;
    staticHelpers: Record<string, { strategyId: string; externalTopology: string; topologyIds: string[]; upstreamSpec: string }>;
    staticCombinators: Record<string, { strategyId: string; parameterization: string; upstreamSpec: string }>;
    sourceStrategies: Record<string, { apiId: string; productionPolicy: string; bindingKind?: 'constant'; adapterKind?: string; responsePolicy?: string; meaning: string; upstreamSpec: string }>;
    dimensions: Record<string, { values: DimensionValue[]; meaning: string }>;
  };
  rkus: RKU[];
  graph: TopologyContext & { rxjsVersion: string; schemaVersion: string };
  profiles: LegacyProfile[];
  manifest: {
    template: SourceRef; profiles: SourceRef; topology: SourceRef; apiSources: SourceRef[];
  };
};
export type RetrievalCandidate = {
  rku: RKU; matchedPhrases: string[]; api: ApiBinding[];
  legacyProfile: LegacyProfile | null; topology: TopologyContext;
  matchedConstraints: Record<string, DimensionValue>;
};
export type RetrievalStatus = 'ambiguous' | 'candidate' | 'constraint-match-within-corpus' | 'api-only' | 'unresolved-api-only' | 'no-compatible-candidate' | 'no-match';
export type RetrievalResult = {
  schemaVersion: string; rxjsVersion: string; query: string;
  constraints: Record<string, DimensionValue>; status: RetrievalStatus;
  candidateCount: number; truncated: boolean; apiMatches: ApiBinding[];
  uncoveredApi: ApiBinding[]; candidates: RetrievalCandidate[];
  nameMatchedContext: { warning: string; profile: LegacyProfile | null; topology: TopologyContext } | null;
  coverage: { apiExportBindings: number; curatedRecords: number; legacyProfiles: number; graphNodes: number; graphEdges: number; apiDocumentationReconciled: boolean };
  provenance: Knowledge['manifest']; caution: string;
};
