import { readFileSync } from 'node:fs';
import { validateKnowledge } from './retrieval.mjs';

const read = path => JSON.parse(readFileSync(new URL('../knowledge/' + path, import.meta.url), 'utf8'));
export const loadKnowledge = () => {
  const knowledge = {
    apiIndex: read('api-index.json'),
    registry: read('dimensions.json'),
    rkus: read('rkus.json'),
    graph: read('upstream/graph.json'),
    profiles: read('upstream/operator-profiles.json'),
    manifest: read('source-manifest.json')
  };
  validateKnowledge(knowledge);
  return knowledge;
};
