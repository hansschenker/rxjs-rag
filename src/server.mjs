import { createServer } from 'node:http';
import { loadKnowledge } from './knowledge.mjs';
import { retrieve, validateKnowledge } from './retrieval.mjs';

const kb = loadKnowledge();
const port = Number(process.env.PORT ?? 8787);
if (!Number.isInteger(port) || port < 1 || port > 65535) throw Error('Invalid PORT');
const send = (res, status, value) => {
  if (res.destroyed || res.writableEnded) return;
  res.writeHead(status, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store' });
  res.end(JSON.stringify(value));
};
const server = createServer(async (req, res) => {
  if (req.method === 'GET' && req.url === '/health') return send(res, 200, { status: 'ok', ...validateKnowledge(kb) });
  if (req.method !== 'POST' || req.url !== '/retrieve') return send(res, 404, { error: 'Use POST /retrieve or GET /health' });
  if (!String(req.headers['content-type'] ?? '').startsWith('application/json')) return send(res, 415, { error: 'Expected application/json' });
  const chunks = [];
  let size = 0;
  try {
    for await (const chunk of req) {
      size += chunk.length;
      if (size > 32768) {
        send(res, 413, { error: 'Request too large' });
        return;
      }
      chunks.push(chunk);
    }
    const request = JSON.parse(Buffer.concat(chunks).toString('utf8'));
    send(res, 200, retrieve(kb, request));
  } catch (error) {
    send(res, 400, { error: error instanceof Error ? error.message : String(error) });
  }
});
server.requestTimeout = 10000;
server.headersTimeout = 10000;
server.listen(port, '127.0.0.1', () => console.error('RxJS RAG at http://127.0.0.1:' + port));
