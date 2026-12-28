import assert from 'node:assert/strict'
import { test } from 'node:test'
import {
  EMPTY, NEVER, concat, defaultIfEmpty, defer, empty, finalize, never,
  of, queueScheduler, race, scheduled, takeUntil, throwError
} from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { complete, trace } from './source-trace.ts'

const clock = () => new TestScheduler((actual, expected) => assert.deepEqual(actual, expected))

test('SRC-06 empty() returns EMPTY and synchronously completes each subscriber without a value', () => {
  assert.equal(empty(), EMPTY)
  const order: string[] = []
  for (const name of ['A', 'B']) {
    const subscription = empty().pipe(finalize(() => order.push(name + ' released'))).subscribe({
      next: () => assert.fail('unexpected value'),
      error: assert.fail,
      complete: () => order.push(name + ' complete')
    })
    assert.equal(subscription.closed, true)
    order.push(name + ' returned')
  }
  assert.deepEqual(order, ['A complete', 'A released', 'A returned', 'B complete', 'B released', 'B returned'])
})

test('SRC-06 never() returns NEVER and leaves independently closable subscriptions open', () => {
  assert.equal(never(), NEVER)
  const released: string[] = []
  const a = trace(never().pipe(finalize(() => released.push('A'))))
  const b = trace(never().pipe(finalize(() => released.push('B'))))
  assert.equal(a.connection.closed, false)
  a.connection.unsubscribe()
  a.connection.unsubscribe()
  assert.equal(b.connection.closed, false)
  assert.deepEqual(released, ['A'])
  b.connection.unsubscribe()
  assert.deepEqual(released, ['A', 'B'])
  assert.deepEqual([a.events, b.events], [[], []])
})

test('SRC-06 no next can mean immediate completion, failure or an open connection', () => {
  const reason = new Error('offline')
  const ongoing = trace(never())
  assert.deepEqual(trace(empty()).events, [complete])
  assert.deepEqual(trace(throwError(() => reason)).events, [reason])
  assert.deepEqual(ongoing.events, [])
  assert.equal(ongoing.connection.closed, false)
  ongoing.connection.unsubscribe()
})

test('SRC-06 empty(scheduler) schedules completion for each observer and can be cancelled before flush', () => {
  const scheduler = clock()
  const result = empty(scheduler)
  assert.notEqual(result, EMPTY)
  const first = trace(result)
  const second = trace(result)
  assert.deepEqual([first.events, second.events], [[], []])
  first.connection.unsubscribe()
  scheduler.flush()
  assert.deepEqual(first.events, [])
  assert.deepEqual(second.events, [complete])
  assert.equal(second.connection.closed, true)
  assert.equal(scheduler.frame, 0)
})

test('SRC-06 scheduled([], scheduler) matches scheduled empty completion on a virtual clock', () => {
  const scheduler = clock()
  scheduler.run(({ expectObservable }) => {
    expectObservable(empty(scheduler), '---^').toBe('---|')
    expectObservable(scheduled([], scheduler), '---^').toBe('---|')
  })
})

test('SRC-06 a scheduler need not defer empty completion past subscribe', () => {
  const { events, connection } = trace(empty(queueScheduler))
  assert.deepEqual(events, [complete])
  assert.equal(connection.closed, true)
})

test('SRC-06 empty advances concat immediately while never prevents the next subscription', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const later = cold('--x-|')
    const blocked = cold('--x-|')
    expectObservable(concat(empty(), later), '-^').toBe('---x-|')
    expectSubscriptions(later.subscriptions).toBe('-^---!')
    expectObservable(concat(never(), blocked), '-^-----!').toBe('-------')
    expectSubscriptions(blocked.subscriptions).toBe([])
  })
})

test('SRC-06 silence does not authorize a fallback until the input completes', () => {
  clock().run(({ expectObservable }) => {
    expectObservable(empty().pipe(defaultIfEmpty('x'))).toBe('(x|)')
    expectObservable(never().pipe(defaultIfEmpty('x')), '^----!').toBe('-----')
  })
})

test('SRC-06 a stop value ends never through takeUntil and releases the notifier', () => {
  const scheduler = clock()
  const releases: number[] = []
  scheduler.run(({ cold, expectObservable, expectSubscriptions }) => {
    const stop = cold('---s--|')
    const silent = never().pipe(finalize(() => releases.push(scheduler.frame)))
    expectObservable(silent.pipe(takeUntil(stop)), '-^').toBe('----|')
    expectSubscriptions(stop.subscriptions).toBe('-^--!')
  })
  assert.deepEqual(releases, [4])
})

test('SRC-06 empty can decide a race before later setup, while never cannot win', () => {
  let starts = 0
  const sensor = defer(() => { starts++; return of(7) })
  assert.deepEqual(trace(race(empty(), sensor)).events, [complete])
  assert.equal(starts, 0)
  assert.deepEqual(trace(race(never(), sensor)).events, [7, complete])
  assert.equal(starts, 1)
})
