import assert from 'node:assert/strict'
import { test } from 'node:test'
import { EMPTY, Observable, Subject, defer, iif, of, throwError } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { complete, trace } from './source-trace.ts'

const clock = () => new TestScheduler((actual, expected) => assert.deepEqual(actual, expected))

test('SRC-03 iif reads the condition once per connection and keeps that branch as the flag changes', () => {
  const left = new Subject<number>()
  const right = new Subject<number>()
  let useLeft = true
  let checks = 0
  const choice$ = iif(() => {
    checks++
    return useLeft
  }, left, right)

  assert.equal(checks, 0)
  const a = trace(choice$)
  useLeft = false
  const b = trace(choice$)
  left.next(1)
  right.next(2)
  left.next(3)
  assert.deepEqual(a.events, [1, 3])
  assert.deepEqual(b.events, [2])
  assert.equal(checks, 2)
  a.connection.unsubscribe()
  assert.equal(left.observed, false)
  assert.equal(right.observed, true)
  b.connection.unsubscribe()
})

test('SRC-03 iif connects only to the selected input and cancellation is silent', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const left = cold('---a---b--|')
    const right = cold('-x--y----|')
    const choice$ = iif(() => false, left, right)
    expectObservable(choice$, '--^---!').toBe('---x')
    expectSubscriptions(left.subscriptions).toBe([])
    expectSubscriptions(right.subscriptions).toBe('--^---!')
  })
})

test('SRC-03 iif inherits the selected live producer timing without replay', () => {
  clock().run(({ hot, expectObservable, expectSubscriptions }) => {
    const live = hot('-a--b--c-|')
    const choice$ = iif(() => true, live, EMPTY)
    expectObservable(choice$, '---^').toBe('----b--c-|')
    expectSubscriptions(live.subscriptions).toBe('---^-----!')
  })
})

test('SRC-03 iif evaluates argument expressions immediately but defer starts only the chosen work', () => {
  const calls: string[] = []
  const open = (name: string) => {
    calls.push(name)
    return of(name)
  }
  const eager$ = iif(() => true, open('left'), open('right'))
  assert.deepEqual(calls, ['left', 'right'])
  assert.deepEqual(trace(eager$).events, ['left', complete])
  const lazy$ = iif(() => false, defer(() => open('A')), defer(() => open('B')))
  assert.deepEqual(calls, ['left', 'right'])
  assert.deepEqual(trace(lazy$).events, ['B', complete])
  assert.deepEqual(calls, ['left', 'right', 'B'])
})

test('SRC-03 iif leaves an already started, unselected Promise running', async () => {
  const calls: string[] = []
  const pending = Promise.resolve().then(() => calls.push('finished'))
  const selected = trace(iif(() => false, pending, of('local')))
  assert.deepEqual(selected.events, ['local', complete])
  await pending
  assert.deepEqual(calls, ['finished'])
  assert.deepEqual(selected.events, ['local', complete])
})

test('SRC-03 iif condition failure errors without connecting either branch', () => {
  const failure = new Error('condition')
  let started = 0
  const input$ = new Observable(() => { started++ })
  const choice$ = iif(() => { throw failure }, input$, input$)
  assert.deepEqual(trace(choice$).events, [failure])
  assert.equal(started, 0)
})

test('SRC-03 iif passes on the chosen error without falling back', () => {
  let fallbackStarts = 0
  const failure = new Error('offline')
  const choice$ = iif(() => true, throwError(() => failure), defer(() => of(++fallbackStarts)))
  assert.deepEqual(trace(choice$).events, [failure])
  assert.equal(fallbackStarts, 0)
})

test('SRC-03 iif converts only the chosen input and EMPTY explicitly completes the other branch', () => {
  let enabled = true
  const choice$ = iif(() => enabled, [4, 5], EMPTY)
  assert.deepEqual(trace(choice$).events, [4, 5, complete])
  enabled = false
  assert.deepEqual(trace(choice$).events, [complete])
})

test('SRC-03 iif has no implicit empty alternative in 7.8.2', () => {
  let enabled = true
  // @ts-expect-error Probe JavaScript behavior outside the required three-argument signature.
  const choice$ = iif(() => enabled, of(1))
  assert.deepEqual(trace(choice$).events, [1, complete])
  enabled = false
  const missing = trace(choice$)
  assert.equal(missing.events.length, 1)
  assert.ok(missing.events[0] instanceof TypeError)
  assert.equal(missing.connection.closed, true)
})

test('SRC-03 iif adds no sharing even when two consumers choose the same cold input', () => {
  let starts = 0
  const choice$ = iif(() => true, defer(() => of(++starts)), EMPTY)
  assert.deepEqual(trace(choice$).events, [1, complete])
  assert.deepEqual(trace(choice$).events, [2, complete])
})
