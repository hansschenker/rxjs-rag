import assert from 'node:assert/strict'
import { EventEmitter } from 'node:events'
import { test } from 'node:test'
import { fromEvent, fromEventPattern, take, UnsubscriptionError } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { complete, trace } from './source-trace.ts'

type Handler = (...args: unknown[]) => void

test('SRC-02 fromEvent installs independent handlers only while connected to a live target', () => {
  const target = new EventEmitter()
  const source$ = fromEvent(target, 'value')
  const clock = new TestScheduler((actual, expected) => assert.deepEqual(actual, expected))
  const left: [number, unknown][] = []
  const right: [number, unknown][] = []
  const record = (events: [number, unknown][]) => source$.subscribe(value => events.push([clock.now(), value]))
  assert.equal(target.listenerCount('value'), 0)
  target.emit('value', 'before')
  const first = record(left)
  const [firstHandler] = target.listeners('value')
  clock.schedule(() => target.emit('value', 'A'), 1)
  clock.schedule(() => {
    const second = record(right)
    const [, secondHandler] = target.listeners('value')
    assert.notEqual(firstHandler, secondHandler)
    target.emit('value', 'B')
    first.unsubscribe()
    assert.deepEqual(target.listeners('value'), [secondHandler])
    clock.schedule(() => second.unsubscribe(), 2)
  }, 2)
  clock.schedule(() => target.emit('value', 'C'), 3)
  clock.schedule(() => target.emit('value', 'after'), 5)
  clock.flush()
  assert.deepEqual(left, [[1, 'A'], [2, 'B']])
  assert.deepEqual(right, [[2, 'B'], [3, 'C']])
  assert.equal(target.listenerCount('value'), 0)
})

test('SRC-02 fromEvent prefers the DOM pair and passes the same options and handler to removal', () => {
  const calls: unknown[][] = []
  const target = {
    addEventListener: (...args: unknown[]) => { calls.push(['add', ...args]) },
    removeEventListener: (...args: unknown[]) => { calls.push(['remove', ...args]) },
    addListener: () => assert.fail('unexpected Node registration'),
    removeListener: () => assert.fail('unexpected Node removal')
  }
  const options = { capture: true, passive: true }
  const source$ = fromEvent(target, 'move', options, (value: number) => value * 2)
  const { events, connection } = trace(source$)
  const handler = calls[0][2] as Handler
  handler(4)
  connection.unsubscribe()
  connection.unsubscribe()
  assert.deepEqual(events, [8])
  assert.deepEqual(calls, [['add', 'move', handler, options], ['remove', 'move', handler, options]])
  assert.equal(calls[0][3], options)
  assert.equal(calls[1][3], options)
})

test('SRC-02 fromEvent once detaches a host listener without completing the RxJS connection', () => {
  const target = new EventTarget()
  const first = new Event('ready')
  const { events, connection } = trace(fromEvent(target, 'ready', { once: true }))
  target.dispatchEvent(first)
  target.dispatchEvent(new Event('ready'))
  assert.deepEqual(events, [first])
  assert.equal(connection.closed, false)
  connection.unsubscribe()
  assert.deepEqual(events, [first])
})

test('SRC-02 fromEvent prefers the Node pair to on/off, and on/off to an array-like target', () => {
  const calls: string[] = []
  const jquery = {
    length: 0,
    on: () => { calls.push('on') },
    off: () => { calls.push('off') }
  }
  const hybrid = {
    ...jquery,
    addListener: () => { calls.push('addListener') },
    removeListener: () => { calls.push('removeListener') }
  }
  fromEvent(hybrid, 'value').subscribe().unsubscribe()
  fromEvent(jquery, 'value').subscribe().unsubscribe()
  assert.deepEqual(calls, ['addListener', 'removeListener', 'on', 'off'])
})

test('SRC-02 fromEvent fans out by collection entry and tears down every listener together', () => {
  const a = new EventEmitter()
  const b = new EventEmitter()
  const { events, connection } = trace(fromEvent([a, b, a], 'value'))
  assert.equal(a.listenerCount('value'), 2)
  assert.equal(b.listenerCount('value'), 1)
  b.emit('value', 'B')
  a.emit('value', 'A')
  assert.deepEqual(events, ['B', 'A', 'A'])
  assert.equal(connection.closed, false)
  connection.unsubscribe()
  assert.equal(a.listenerCount('value'), 0)
  assert.equal(b.listenerCount('value'), 0)
  assert.deepEqual(trace(fromEvent([], 'value')).events, [complete])
})

test('SRC-02 fromEvent rejects a bad target at construction but a bad collection member at connection', () => {
  const invalid = {} as never
  assert.throws(() => fromEvent(invalid, 'value'), TypeError)
  const good = new EventEmitter()
  const source$ = fromEvent([good, invalid], 'value')
  const { events, connection } = trace(source$)
  assert.equal(events.length, 1)
  assert.ok(events[0] instanceof TypeError)
  assert.equal(connection.closed, true)
  assert.equal(good.listenerCount('value'), 0)
})

test('SRC-02 fromEvent treats a named error event as data and a throwing selector as failure', () => {
  const target = new EventEmitter()
  const payload = new Error('host event')
  const failure = new Error('selector failed')
  const raw = trace(fromEvent(target, 'error'))
  const projected = trace(fromEvent(target, 'error', () => { throw failure }))
  target.emit('error', payload)
  assert.deepEqual(raw.events, [payload])
  assert.equal(raw.connection.closed, false)
  assert.deepEqual(projected.events, [failure])
  assert.equal(projected.connection.closed, true)
  assert.equal(target.listenerCount('error'), 1)
  raw.connection.unsubscribe()
})

test('SRC-02 event adapters distinguish zero arguments, preserve single values and group multiple arguments', () => {
  const target = new EventEmitter()
  const direct = trace(fromEvent(target, 'value'))
  const pattern = trace(fromEventPattern(
    handler => target.on('value', handler),
    handler => target.off('value', handler)
  ))
  const array = ['x', 'y']
  target.emit('value')
  target.emit('value', undefined)
  target.emit('value', 0)
  target.emit('value', array)
  target.emit('value', 'x', 'y')
  assert.deepEqual(direct.events, [undefined, undefined, 0, array, ['x', 'y']])
  assert.deepEqual(pattern.events, [[], undefined, 0, array, ['x', 'y']])
  for (const { events, connection } of [direct, pattern]) {
    assert.equal(events[3], array)
    assert.notEqual(events[4], array)
    connection.unsubscribe()
  }
})

test('SRC-02 event selectors spread arrays even when the event supplies one array argument', () => {
  const target = new EventEmitter()
  const args = (...values: unknown[]) => values
  const direct = trace(fromEvent(target, 'value', args))
  const pattern = trace(fromEventPattern(
    handler => target.on('value', handler),
    handler => target.off('value', handler),
    args
  ))
  target.emit('value')
  target.emit('value', [1, 2])
  target.emit('value', 1, 2)
  assert.deepEqual(direct.events, [[undefined], [1, 2], [1, 2]])
  assert.deepEqual(pattern.events, [[], [1, 2], [1, 2]])
  direct.connection.unsubscribe()
  pattern.connection.unsubscribe()
})

test('SRC-02 fromEventPattern pairs each exact handler with its own registration token on teardown', () => {
  const handlers: Handler[] = []
  const tokens = [{ id: 1 }, { id: 2 }]
  const removals: [Handler, unknown][] = []
  const source$ = fromEventPattern(
    handler => tokens[handlers.push(handler) - 1],
    (handler, token) => removals.push([handler, token])
  )
  assert.equal(handlers.length, 0)
  const first = trace(source$)
  const second = trace(source$)
  assert.notEqual(handlers[0], handlers[1])
  handlers[0]('first')
  second.connection.unsubscribe()
  handlers[1]('late')
  handlers[0]('still active')
  first.connection.unsubscribe()
  first.connection.unsubscribe()
  assert.deepEqual(first.events, ['first', 'still active'])
  assert.deepEqual(second.events, [])
  assert.deepEqual(removals, [[handlers[1], tokens[1]], [handlers[0], tokens[0]]])
  assert.equal(removals[0][1], tokens[1])
  assert.equal(removals[1][1], tokens[0])
})

test('SRC-02 fromEventPattern synchronous take closes delivery before registration returns its token', () => {
  const order: unknown[] = []
  const source$ = fromEventPattern(handler => {
    order.push('add')
    handler(1)
    handler(2)
    order.push('return')
    return 0
  }, (_, token) => order.push(['remove', token]))
  source$.pipe(take(1)).subscribe({ next: value => order.push(value), complete: () => order.push(complete) })
  assert.deepEqual(order, ['add', 1, complete, 'return', ['remove', 0]])
})

test('SRC-02 fromEventPattern without a remover never invokes even a function-valued token', () => {
  const handlers: Handler[] = []
  let cleanups = 0
  const { events, connection } = trace(fromEventPattern(handler => {
    handlers.push(handler)
    return () => cleanups++
  }))
  handlers[0]('before')
  connection.unsubscribe()
  handlers[0]('after')
  assert.deepEqual(events, ['before'])
  assert.equal(cleanups, 0)
  assert.equal(handlers.length, 1)
})

test('SRC-02 fromEventPattern selector failure detaches the handler with its original token', () => {
  const target = new EventEmitter()
  const failure = new Error('invalid event')
  const tokens: unknown[] = []
  const source$ = fromEventPattern(
    handler => { target.on('value', handler); return 'key' },
    (handler, token) => { tokens.push(token); target.off('value', handler) },
    () => { throw failure }
  )
  const { events, connection } = trace(source$)
  target.emit('value', 1)
  assert.deepEqual(events, [failure])
  assert.equal(connection.closed, true)
  assert.deepEqual(tokens, ['key'])
  assert.equal(target.listenerCount('value'), 0)
})

test('SRC-02 registration failure signals error before either adapter can install its teardown', () => {
  const failure = new Error('registration failed')
  let removals = 0
  const add = () => { throw failure }
  const remove = () => { removals++ }
  const direct$ = fromEvent({ on: add, off: remove }, 'value')
  const pattern$ = fromEventPattern(add, remove)
  for (const source$ of [direct$, pattern$]) {
    const { events, connection } = trace(source$)
    assert.deepEqual(events, [failure])
    assert.equal(connection.closed, true)
  }
  assert.equal(removals, 0)
})

test('SRC-02 explicit removal failure throws UnsubscriptionError without sending a terminal event', () => {
  const failure = new Error('removal failed')
  const add = () => {}
  const remove = () => { throw failure }
  const direct$ = fromEvent({ on: add, off: remove }, 'value')
  const pattern$ = fromEventPattern(add, remove)
  for (const source$ of [direct$, pattern$]) {
    const { events, connection } = trace(source$)
    assert.throws(() => connection.unsubscribe(), (error: unknown) =>
      error instanceof UnsubscriptionError && error.errors.length === 1 && error.errors[0] === failure)
    assert.deepEqual(events, [])
    assert.equal(connection.closed, true)
  }
})
