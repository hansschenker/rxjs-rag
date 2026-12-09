import { loadKnowledge } from './knowledge.mjs';
import { retrieve } from './retrieval.mjs';
try {
  const [query = '', rawConstraints = '{}'] = process.argv.slice(2);
  const result = retrieve(loadKnowledge(), { query, constraints: JSON.parse(rawConstraints) });
  console.log(JSON.stringify(result, null, 2));
} catch (error) {
  console.error(error instanceof Error ? error.message : String(error));
  process.exitCode = 1;
}
