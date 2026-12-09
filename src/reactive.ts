import { defer, of, type Observable } from 'rxjs';
import { retrieve } from './retrieval.mjs';
import type { Knowledge, RetrievalRequest, RetrievalResult } from './types.ts';

// Each connection computes a fresh result against the supplied read-only snapshot.
// No implicit sharing; synchronous CPU work cannot be interrupted mid-computation.
export const retrieve$ = (knowledge: Knowledge, request: RetrievalRequest): Observable<RetrievalResult> =>
  defer(() => of(retrieve(knowledge, request)));
