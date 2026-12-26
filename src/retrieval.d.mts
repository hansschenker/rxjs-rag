import type { Knowledge, RetrievalRequest, RetrievalResult, ApiBinding, TopologyContext } from './types.ts';
export function lookupApi(knowledge: Knowledge, name: string, entryPoint?: string): ApiBinding[];
export function expandTopology(knowledge: Knowledge, implementationId: string | null): TopologyContext;
export function retrieve(knowledge: Knowledge, request: RetrievalRequest): RetrievalResult;
export function validateKnowledge(knowledge: Knowledge): Record<string, number>;
