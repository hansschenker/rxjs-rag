import assert from 'node:assert/strict'
import { test } from 'node:test'
import { map, take } from 'rxjs'
import { ajax, AjaxError, AjaxResponse, AjaxTimeoutError } from 'rxjs/ajax'
import { TestScheduler } from 'rxjs/testing'
import { complete, trace } from './source-trace.ts'

// Drive only the XHR surface used by ajax. No network or browser globals.
function request() {
  const headers: Record<string, string> = {}
  const opens: unknown[][] = []
  const sends: unknown[][] = []
  let aborts = 0
  const xhr = Object.assign(new EventTarget(), {
    upload: new EventTarget(),
    readyState: 0,
    status: 0,
    timeout: 0,
    responseType: '',
    withCredentials: false,
    response: null as unknown,
    responseText: '',
    open(...args: unknown[]) { opens.push(args); xhr.readyState = 1 },
    setRequestHeader(key: string, value: string) { headers[key] = value },
    getAllResponseHeaders: () => 'x-trace: abc',
    send(...args: unknown[]) { sends.push(args) },
    abort() { aborts++; finish('abort') }
  })
  function finish(type: string, status = 0, response: unknown = null) {
    Object.assign(xhr, { readyState: 4, status, response })
    xhr.dispatchEvent(new Event(type))
  }
  const createXHR = () => xhr as unknown as XMLHttpRequest
  return { xhr, createXHR, headers, opens, sends, finish, aborts: () => aborts }
}

test('SRC-06 ajax opens a fresh GET per subscription and completes independently after download', () => {
  const requests: ReturnType<typeof request>[] = []
  const readings = ajax<number>({
    url: '/readings',
    createXHR: () => {
      const current = request()
      requests.push(current)
      return current.createXHR()
    }
  })
  assert.equal(requests.length, 0)
  const first = trace(readings)
  const second = trace(readings)
  assert.equal(requests.length, 2)
  const [a, b] = requests
  assert.deepEqual(a.opens, [['GET', '/readings', true]])
  assert.deepEqual(a.sends, [[]])
  assert.deepEqual(a.headers, { 'x-requested-with': 'XMLHttpRequest' })
  assert.equal(a.xhr.responseType, 'json')
  assert.equal(a.xhr.timeout, 0)
  assert.equal(a.xhr.withCredentials, false)
  a.xhr.dispatchEvent(new Event('progress'))
  a.xhr.upload.dispatchEvent(new Event('load'))
  assert.equal(first.events.length, 0)
  b.finish('load', 200, 42)
  const [result, end] = second.events
  assert.ok(result instanceof AjaxResponse)
  assert.equal(result.type, 'download_load')
  assert.equal(result.status, 200)
  assert.equal(result.response, 42)
  assert.equal(result.responseHeaders['x-trace'], 'abc')
  assert.equal(result.xhr, b.xhr)
  assert.equal(end, complete)
  assert.equal(second.connection.closed, true)
  assert.equal(first.connection.closed, false)
  first.connection.unsubscribe()
  assert.deepEqual([a.aborts(), b.aborts()], [1, 0])
  assert.deepEqual(first.events, [])
})

test('SRC-06 ajax applies query, JSON body, timeout and cross-domain options when subscribed', () => {
  const { createXHR, xhr, headers, opens, sends, finish } = request()
  const result = trace(ajax({
    url: '/readings?unit=C', queryParams: { unit: 'F', city: 'New York' },
    method: 'POST', body: { value: 72 }, headers: { 'X-Sensor': 'A' },
    crossDomain: true, withCredentials: true, timeout: 250, responseType: 'text', createXHR
  }).pipe(map(event => event.response)))
  assert.deepEqual(opens, [['POST', '/readings?unit=F&city=New+York', true]])
  assert.deepEqual(sends, [['{"value":72}']])
  assert.deepEqual(headers, { 'x-sensor': 'A', 'content-type': 'application/json;charset=utf-8' })
  assert.equal(xhr.timeout, 250)
  assert.equal(xhr.withCredentials, true)
  assert.equal(xhr.responseType, 'text')
  finish('load', 201, 'stored')
  assert.deepEqual(result.events, ['stored', complete])
})

test('SRC-06 ajax reports opted-in progress at event time and only download_load completes', () => {
  const clock = new TestScheduler((actual, expected) => assert.deepEqual(actual, expected))
  clock.run(({ expectObservable }) => {
    const { createXHR, xhr, finish } = request()
    const events = ajax({
      url: '/upload', method: 'POST', body: 'data', createXHR,
      includeUploadProgress: true, includeDownloadProgress: true
    }).pipe(map(event => event.type.endsWith('_progress')
      ? [event.type, event.loaded, event.total] : event.type))
    function progress(target: EventTarget, type: string, loaded: number, frame: number) {
      clock.schedule(() => target.dispatchEvent(Object.assign(new Event(type), { loaded, total: 4 })), frame)
    }
    progress(xhr.upload, 'loadstart', 0, 2)
    progress(xhr.upload, 'progress', 2, 3)
    progress(xhr.upload, 'load', 4, 4)
    progress(xhr, 'loadstart', 0, 6)
    progress(xhr, 'progress', 3, 7)
    clock.schedule(() => finish('load', 200), 9)
    expectObservable(events, '-^').toBe('--abc-de-(f|)', {
      a: 'upload_loadstart', b: ['upload_progress', 2, 4], c: 'upload_load',
      d: 'download_loadstart', e: ['download_progress', 3, 4], f: 'download_load'
    })
  })
})

test('SRC-06 ajax uses the load status threshold, including status zero and no-content loads', () => {
  for (const status of [0, 204, 304, 399, 400, 503]) {
    const { createXHR, finish, aborts } = request()
    const result = trace(ajax({ url: '/data', createXHR }).pipe(map(event => [event.status, event.response])))
    finish('load', status, status === 204 ? null : 'data')
    if (status < 400) {
      assert.deepEqual(result.events, [[status, status === 204 ? null : 'data'], complete])
    } else {
      assert.equal(result.events.length, 1)
      const [failure] = result.events
      assert.ok(failure instanceof AjaxError)
      assert.equal(failure.status, status)
      assert.equal(failure.response, 'data')
    }
    assert.equal(aborts(), 0)
  }
})

test('SRC-06 ajax distinguishes external abort, network error and timeout from unsubscription', () => {
  for (const event of ['abort', 'error', 'timeout']) {
    const { createXHR, finish } = request()
    const { events, connection } = trace(ajax({ url: '/data', createXHR }))
    finish(event)
    const [failure] = events
    assert.equal(events.length, 1)
    assert.ok(failure instanceof AjaxError)
    assert.equal(failure instanceof AjaxTimeoutError, event === 'timeout')
    assert.equal(failure.status, 0)
    assert.equal(connection.closed, true)
  }
})

test('SRC-06 ajax can emit progress before an HTTP error with no final response or completion', () => {
  const { createXHR, xhr, finish } = request()
  const { events } = trace(ajax({ url: '/data', createXHR, includeDownloadProgress: true }).pipe(map(e => e.type)))
  xhr.dispatchEvent(new Event('progress'))
  finish('load', 404)
  assert.equal(events.length, 2)
  assert.equal(events[0], 'download_progress')
  assert.ok(events[1] instanceof AjaxError)
  assert.equal(events[1].status, 404)
})

test('SRC-06 ajax cancellation aborts a pending request once, at the closing frame, without a terminal', () => {
  const clock = new TestScheduler((actual, expected) => assert.deepEqual(actual, expected))
  const lifetime: number[] = []
  clock.run(({ expectObservable }) => {
    const { xhr, createXHR, finish } = request()
    xhr.addEventListener('abort', () => lifetime.push(clock.frame))
    const source = ajax({ url: '/data', createXHR: () => { lifetime.push(clock.frame); return createXHR() } })
    expectObservable(source, '--^---!').toBe('-------')
    clock.schedule(() => finish('load', 200, 'late'), 8)
  })
  assert.deepEqual(lifetime, [2, 6])
})

test('SRC-06 ajax take(1) can abort on progress while a separate progress observer receives abort', () => {
  const { createXHR, xhr, aborts } = request()
  const failures: unknown[] = []
  const result = trace(ajax({
    url: '/data', createXHR, includeDownloadProgress: true,
    progressSubscriber: { error: err => failures.push(err) }
  }).pipe(map(event => event.type), take(1)))
  xhr.dispatchEvent(new Event('progress'))
  assert.deepEqual(result.events, ['download_progress', complete])
  assert.equal(aborts(), 1)
  assert.equal(failures.length, 1)
  assert.ok(failures[0] instanceof AjaxError)
  assert.equal(failures[0].message, 'aborted')
})

test('SRC-06 ajax validates the URL and creates the transport during subscription', () => {
  let creates = 0
  const failure = new Error('XHR unavailable')
  const createXHR = (): never => { creates++; throw failure }
  const missing = ajax({ url: '', createXHR })
  const unavailable = ajax({ url: '/data', createXHR })
  assert.ok(trace(missing).events[0] instanceof TypeError)
  assert.equal(creates, 0)
  assert.deepEqual(trace(unavailable).events, [failure])
  assert.equal(creates, 1)
})

test('SRC-06 ajax 7.8.2 send failure occurs before the abort teardown is registered', () => {
  const { xhr, createXHR, aborts } = request()
  const failure = new Error('cannot send')
  xhr.send = () => { throw failure }
  assert.deepEqual(trace(ajax({ url: '/data', createXHR })).events, [failure])
  assert.equal(aborts(), 0)
})

test('SRC-06 ajax synchronous transport can deliver and finish before subscribe returns', () => {
  const { xhr, opens, createXHR, finish, aborts } = request()
  xhr.send = () => finish('load', 200, 'sync')
  const result = trace(ajax({ url: '/data', async: false, createXHR, timeout: 50 }).pipe(map(e => e.response)))
  assert.deepEqual(opens, [['GET', '/data', false]])
  assert.deepEqual(result.events, ['sync', complete])
  assert.equal(result.connection.closed, true)
  assert.equal(xhr.timeout, 0)
  assert.equal(xhr.responseType, '')
  assert.equal(aborts(), 0)
})

test('SRC-06 ajax forwards response construction failures on the error channel', () => {
  const { xhr, createXHR } = request()
  const result = trace(ajax({ url: '/data', createXHR }))
  // The JSON fallback is used when the transport has only responseText.
  Reflect.deleteProperty(xhr, 'response')
  Object.assign(xhr, { readyState: 4, status: 200, responseText: '{' })
  xhr.dispatchEvent(new Event('load'))
  assert.equal(result.events.length, 1)
  assert.ok(result.events[0] instanceof SyntaxError)
})
