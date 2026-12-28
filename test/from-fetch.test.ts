import assert from 'node:assert/strict'
import { getEventListeners } from 'node:events'
import { test, type TestContext } from 'node:test'
import { setImmediate as afterReactions } from 'node:timers/promises'
import { EMPTY, Observable, Subject, switchMap, take } from 'rxjs'
import { fromFetch } from 'rxjs/fetch'
import { complete, trace } from './source-trace.ts'

// Resolve headers and finish the body independently. No real requests or clock delays.
function fetchHost(t: TestContext) {
  const requests: {
    input: string | Request
    init: RequestInit
    signal: AbortSignal
    respond: (response: Response) => void
    fail: (error: unknown) => void
  }[] = []
  t.mock.method(globalThis, 'fetch', (input: string | Request, init: RequestInit) => {
    const { signal } = init
    assert.ok(signal)
    return new Promise<Response>((respond, fail) => {
      requests.push({ input, init, signal, respond, fail })
      const abort = () => fail(signal.reason)
      if (signal.aborted) abort()
      else signal.addEventListener('abort', abort, { once: true })
    })
  })
  return requests
}

test('SRC-06 fromFetch starts a separate request per subscription and cancels only the departing consumer', async t => {
  const requests = fetchHost(t)
  const init = { method: 'HEAD' }
  const data$ = fromFetch('/readings', init)
  assert.equal(requests.length, 0)
  const a = trace(data$)
  const b = trace(data$)
  assert.equal(requests.length, 2)
  const [first, second] = requests
  assert.equal(first.input, '/readings')
  assert.equal(first.init.method, 'HEAD')
  assert.deepEqual(init, { method: 'HEAD' })
  assert.notEqual(first.init, second.init)
  assert.notEqual(first.signal, second.signal)
  a.connection.unsubscribe()
  assert.equal(first.signal.aborted, true)
  assert.equal(second.signal.aborted, false)
  const response = new Response()
  second.respond(response)
  assert.deepEqual(b.events, [])
  await afterReactions()
  assert.deepEqual(a.events, [])
  assert.deepEqual(b.events, [response, complete])
  assert.equal(second.signal.aborted, false)
})

test('SRC-06 fromFetch delivers a non-OK Response as a value and does not read its body', async t => {
  const requests = fetchHost(t)
  const request = new Request('https://example.invalid/readings')
  const { events } = trace(fromFetch(request))
  assert.equal(requests[0].input, request)
  const response = new Response('offline', { status: 503 })
  requests[0].respond(response)
  await afterReactions()
  assert.deepEqual(events, [response, complete])
  assert.equal(response.bodyUsed, false)
  assert.equal(await response.text(), 'offline')
})

test('SRC-06 fromFetch take(1) on the raw Response preserves body access after headers', async t => {
  const requests = fetchHost(t)
  const controller = new AbortController()
  const { events } = trace(fromFetch('/log', { signal: controller.signal }).pipe(take(1)))
  let finish!: () => void
  const response = new Response(new ReadableStream({
    start(body) {
      finish = () => {
        body.enqueue(new TextEncoder().encode('later'))
        body.close()
      }
    }
  }))
  requests[0].respond(response)
  await afterReactions()
  assert.deepEqual(events, [response, complete])
  assert.equal(getEventListeners(controller.signal, 'abort').length, 0)
  controller.abort()
  assert.equal(requests[0].signal.aborted, false)
  finish()
  assert.equal(await response.text(), 'later')
})

test('SRC-06 fromFetch reports a transport rejection without aborting again', async t => {
  const requests = fetchHost(t)
  const { events } = trace(fromFetch('/log'))
  const failure = new TypeError('network unavailable')
  requests[0].fail(failure)
  await afterReactions()
  assert.deepEqual(events, [failure])
  assert.equal(requests[0].signal.aborted, false)
})

for (const when of ['before subscription', 'while fetching']) {
  test('SRC-06 fromFetch forwards an external abort ' + when + ' and reports the rejection asynchronously', async t => {
    const requests = fetchHost(t)
    const outer = new AbortController()
    if (when === 'before subscription') outer.abort()
    const { events, connection } = trace(fromFetch('/readings', { signal: outer.signal }))
    const { signal } = requests[0]
    assert.notEqual(signal, outer.signal)
    if (!outer.signal.aborted) {
      assert.equal(getEventListeners(outer.signal, 'abort').length, 1)
      outer.abort()
    }
    assert.equal(signal.aborted, true)
    assert.equal(connection.closed, false)
    await afterReactions()
    assert.deepEqual(events, [signal.reason])
    assert.equal(signal.reason.name, 'AbortError')
    assert.equal(connection.closed, true)
    assert.equal(getEventListeners(outer.signal, 'abort').length, 0)
  })
}

test('SRC-06 fromFetch cancels body retrieval inside selector but not in a later switchMap', async t => {
  const requests = fetchHost(t)
  const read = (response: Response) => response.text()
  const inside = trace(fromFetch('/log', { selector: read }))
  const outside = trace(fromFetch('/log').pipe(switchMap(read)))
  assert.equal('selector' in requests[0].init, false)
  let finish!: () => void
  const body = new Response(new ReadableStream({ start: control => { finish = () => control.close() } }))
  const other = body.clone()
  requests[0].respond(body)
  requests[1].respond(other)
  await afterReactions()
  assert.ok(body.bodyUsed && other.bodyUsed)
  assert.ok(!inside.connection.closed && !outside.connection.closed)
  inside.connection.unsubscribe()
  outside.connection.unsubscribe()
  assert.equal(requests[0].signal.aborted, true)
  assert.equal(requests[1].signal.aborted, false)
  // The test host can still finish the streams. Neither consumer should receive anything.
  finish()
  await afterReactions()
  assert.deepEqual(inside.events, [])
  assert.deepEqual(outside.events, [])
})

test('SRC-06 fromFetch follows the selected input for zero or many values, then completes without abort', async t => {
  const requests = fetchHost(t)
  const none = trace(fromFetch('/none', { selector: () => EMPTY }))
  const chunks = new Subject<string>()
  const many = trace(fromFetch('/many', { selector: () => chunks }))
  for (const request of requests) request.respond(new Response())
  chunks.next('before headers')
  await afterReactions()
  assert.deepEqual(none.events, [complete])
  assert.equal(many.connection.closed, false)
  chunks.next('a')
  chunks.next('b')
  chunks.complete()
  assert.deepEqual(many.events, ['a', 'b', complete])
  assert.ok(requests.every(request => !request.signal.aborted))
})

test('SRC-06 fromFetch take(1) during selection aborts and detaches the selected input', async t => {
  const requests = fetchHost(t)
  const chunks = new Subject<string>()
  const { events } = trace(fromFetch('/many', { selector: () => chunks }).pipe(take(1)))
  requests[0].respond(new Response())
  await afterReactions()
  assert.equal(chunks.observed, true)
  chunks.next('a')
  assert.equal(chunks.observed, false)
  assert.equal(requests[0].signal.aborted, true)
  assert.deepEqual(events, ['a', complete])
})

test('SRC-06 fromFetch external abort does not terminate an unrelated selected input', async t => {
  const requests = fetchHost(t)
  const outer = new AbortController()
  const other = new Subject<string>()
  const { events, connection } = trace(fromFetch('/data', { signal: outer.signal, selector: () => other }))
  requests[0].respond(new Response())
  await afterReactions()
  outer.abort()
  assert.equal(requests[0].signal.aborted, true)
  assert.equal(connection.closed, false)
  other.next('still connected')
  other.complete()
  assert.deepEqual(events, ['still connected', complete])
  assert.equal(getEventListeners(outer.signal, 'abort').length, 0)
})

test('SRC-06 fromFetch sends selector throws, invalid inputs and body parsing failures to the error channel', async t => {
  const requests = fetchHost(t)
  const failure = new Error('unexpected response')
  const thrown = trace(fromFetch('/data', { selector: () => { throw failure } }))
  const invalid = trace(fromFetch('/data', { selector: () => null as never }))
  const parse = trace(fromFetch('/data', { selector: response => response.json() }))
  for (const request of requests) request.respond(new Response('invalid JSON'))
  await afterReactions()
  assert.deepEqual(thrown.events, [failure])
  assert.equal(invalid.events.length, 1)
  assert.ok(invalid.events[0] instanceof TypeError)
  assert.equal(parse.events.length, 1)
  assert.ok(parse.events[0] instanceof SyntaxError)
  assert.ok(requests.every(request => !request.signal.aborted))
})

test('SRC-06 fromFetch forwards values and then a selected error without aborting', async t => {
  const requests = fetchHost(t)
  const chunks = new Subject<number>()
  const { events } = trace(fromFetch('/data', { selector: () => chunks }))
  requests[0].respond(new Response())
  await afterReactions()
  const failure = new Error('broken body')
  chunks.next(1)
  chunks.error(failure)
  assert.deepEqual(events, [1, failure])
  assert.equal(requests[0].signal.aborted, false)
})

test('SRC-06 fromFetch can enter selector setup after cancellation if fetch already fulfilled', async t => {
  const requests = fetchHost(t)
  const steps: string[] = []
  const { events, connection } = trace(fromFetch('/log', {
    selector: () => new Observable(subscriber => {
      steps.push('closed ' + subscriber.closed)
      subscriber.next('late')
      return () => steps.push('released')
    })
  }))
  requests[0].respond(new Response())
  // Fulfilment has queued the reaction, but it has not yet run.
  connection.unsubscribe()
  assert.equal(requests[0].signal.aborted, true)
  assert.deepEqual(steps, [])
  await afterReactions()
  assert.deepEqual(steps, ['closed true', 'released'])
  assert.deepEqual(events, [])
})
