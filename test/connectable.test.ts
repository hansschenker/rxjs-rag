import assert from 'node:assert/strict'
import { test } from 'node:test'
import { NEVER, ReplaySubject, Subject, concat, connectable, defer, finalize, of, partition, take, throwError } from 'rxjs'
import type { Subscription } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { complete, trace } from './source-trace.ts'

test('SRC-05 connectable creates the connector immediately and waits for connect() to start work', () => {
  let subjects = 0
  let starts = 0
  const shared = connectable(defer(() => of(++starts)), {
    connector: () => { subjects++; return new Subject<number>() }
  })
  assert.equal(subjects, 1)
  const early = trace(shared)
  early.connection.unsubscribe()
  const ready = trace(shared)
  assert.equal(starts, 0)
  const upstream = shared.connect()
  assert.equal(upstream.closed, true)
  assert.equal(subjects, 2)
  assert.deepEqual(early.events, [])
  assert.deepEqual(ready.events, [1, complete])
})

test('SRC-05 connectable requires a connector factory when a config is supplied', () => {
  // @ts-expect-error In 7.8.2 only the entire config can be omitted.
  assert.throws(() => connectable(NEVER, { resetOnDisconnect: false }), TypeError)
})

test('SRC-05 connectable shares one timed execution across arrivals, departures and a gap with no consumers', () => {
  const clock = new TestScheduler((actual, expected) => assert.deepEqual(actual, expected))
  clock.run(({ cold, expectObservable, expectSubscriptions }) => {
    const source = cold('-a-b-c-d-e-|')
    const shared = connectable(source)
    clock.schedule(() => shared.connect(), 2)
    expectObservable(shared, '^-----!').toBe('---a-b')
    expectObservable(shared, '----^---!').toBe('-----b-c')
    expectObservable(shared, '----------^').toBe('-----------e-|')
    expectSubscriptions(source.subscriptions).toBe('--^----------!')
  })
})

test('SRC-05 connectable can start without consumers and reuses the open connection until manual teardown', () => {
  const source = new Subject<number>()
  let releases = 0
  const shared = connectable(source.pipe(finalize(() => releases++)))
  const upstream = shared.connect()
  assert.equal(source.observed, true)
  source.next(1)
  const first = trace(shared.pipe(take(1)))
  source.next(2)
  assert.deepEqual(first.events, [2, complete])
  assert.equal(shared.connect(), upstream)
  assert.equal(releases, 0)
  upstream.unsubscribe()
  upstream.unsubscribe()
  assert.equal(releases, 1)
  assert.equal(source.observed, false)
})

test('SRC-05 connectable default manual reset leaves earlier consumers open on the old subject', () => {
  const source = new Subject<number>()
  const shared = connectable(source)
  const early = trace(shared)
  const first = shared.connect()
  source.next(1)
  first.unsubscribe()
  assert.equal(source.observed, false)
  source.next(2)
  const late = trace(shared)
  const second = shared.connect()
  assert.notEqual(second, first)
  source.next(3)
  source.complete()
  assert.deepEqual(late.events, [3, complete])
  assert.equal(second.closed, true)
  assert.deepEqual(early.events, [1])
  assert.equal(early.connection.closed, false)
  early.connection.unsubscribe()
})

test('SRC-05 connectable resetOnDisconnect false keeps live consumers and replay across a connection gap', () => {
  const source = new Subject<number>()
  const shared = connectable(source, { connector: () => new ReplaySubject<number>(1), resetOnDisconnect: false })
  const early = trace(shared)
  const first = shared.connect()
  source.next(1)
  source.next(2)
  first.unsubscribe()
  assert.equal(source.observed, false)
  source.next(3)
  const late = trace(shared)
  assert.deepEqual(late.events, [2])
  shared.connect()
  source.next(4)
  source.complete()
  assert.deepEqual(early.events, [1, 2, 4, complete])
  assert.deepEqual(late.events, [2, 4, complete])
})

for (const terminal of ['complete', 'error'] as const) {
  const failure = new Error('source')
  const end = terminal === 'complete' ? complete : failure
  const run = (n: number) => terminal === 'complete' ? of(n) : concat(of(n), throwError(() => failure))

  test(`SRC-05 connectable resets after synchronous ${terminal} and restarts for a fresh group`, () => {
    let starts = 0
    const shared = connectable(defer(() => run(++starts)))
    const a = trace(shared)
    const b = trace(shared)
    const first = shared.connect()
    assert.equal(first.closed, true)
    assert.deepEqual(a.events, [1, end])
    assert.deepEqual(b.events, [1, end])
    const late = trace(shared)
    assert.deepEqual(late.events, [])
    assert.notEqual(shared.connect(), first)
    assert.deepEqual(late.events, [2, end])
  })

  test(`SRC-05 connectable retains ${terminal} without reset even when reconnecting starts new source work`, () => {
    let starts = 0
    const shared = connectable(defer(() => run(++starts)), {
      connector: () => new ReplaySubject<number>(1),
      resetOnDisconnect: false
    })
    shared.connect()
    const late = trace(shared)
    assert.deepEqual(late.events, [1, end])
    assert.equal(late.connection.closed, true)
    shared.connect()
    assert.equal(starts, 2)
    assert.deepEqual(trace(shared).events, [1, end])
  })
}

test('SRC-05 connectable lets both partition branches attach before one synchronous input starts', () => {
  let starts = 0
  const shared = connectable(defer(() => { starts++; return [1, 2, 3, 4] }))
  const [even, odd] = partition(shared, n => n % 2 === 0)
  const yes = trace(even)
  const no = trace(odd)
  assert.equal(starts, 0)
  shared.connect()
  assert.equal(starts, 1)
  assert.deepEqual(yes.events, [2, 4, complete])
  assert.deepEqual(no.events, [1, 3, complete])
})

// 7.8.2 assigns the connection handle only after subscribe returns.
test('SRC-05 connectable can start twice on reentrant connect() during synchronous startup', () => {
  let starts = 0
  let releases = 0
  const shared = connectable(defer(() => concat(of(++starts), NEVER).pipe(finalize(() => releases++))))
  const handles: Subscription[] = []
  const values: number[] = []
  const consumer = shared.subscribe(n => {
    values.push(n)
    if (n === 1) handles.push(shared.connect())
  })
  const outer = shared.connect()
  assert.deepEqual(values, [1, 2])
  assert.notEqual(outer, handles[0])
  assert.equal(shared.connect(), outer)
  outer.unsubscribe()
  assert.equal(releases, 1)
  handles[0].unsubscribe()
  assert.equal(releases, 2)
  consumer.unsubscribe()
})
