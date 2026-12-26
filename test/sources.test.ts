import assert from 'node:assert/strict'
import { test } from 'node:test'
import { defer, from, generate, of, range, take, tap, type Observable } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'

const complete = Symbol('complete')

function trace(source$: Observable<unknown>) {
  const events: unknown[] = []
  const connection = source$.subscribe({
    next: value => events.push(value),
    error: error => events.push(error),
    complete: () => events.push(complete)
  })
  return { events, connection }
}

const virtualClock = () => new TestScheduler((actual, expected) => assert.deepEqual(actual, expected))

test('SRC-01 of emits each argument intact, from reads the array at connection', () => {
  const values = [1, 2]
  const whole$ = of(values)
  const items$ = from(values)
  assert.equal(trace(whole$).events[0], values)
  assert.deepEqual(trace(items$).events, [1, 2, complete])
  values.push(3)
  assert.deepEqual(trace(whole$).events, [[1, 2, 3], complete])
  assert.deepEqual(trace(items$).events, [1, 2, 3, complete])
})

test('SRC-01 of distinguishes no arguments, empty containers, null and undefined', () => {
  assert.deepEqual(trace(of()).events, [complete])
  assert.deepEqual(trace(of([], null, undefined, 0, 0)).events, [[], null, undefined, 0, 0, complete])
  assert.deepEqual(trace(from([])).events, [complete])
})

test('SRC-01 of keeps a description as data, from preserves its identity and activation policy', () => {
  let starts = 0
  const source$ = defer(() => of(++starts))
  assert.equal(trace(of(source$)).events[0], source$)
  assert.equal(from(source$), source$)
  assert.equal(starts, 0)
  assert.deepEqual(trace(from(source$)).events, [1, complete])
  assert.deepEqual(trace(from(source$)).events, [2, complete])
})

test('SRC-01 from closes a one-shot iterator on cancellation, defer can supply a fresh one', () => {
  const visits: string[] = []
  function* values() {
    try {
      visits.push('first')
      yield 1
      visits.push('second')
      yield 2
    } finally {
      visits.push('closed')
    }
  }
  const once$ = from(values())
  assert.deepEqual(visits, [])
  assert.deepEqual(trace(once$.pipe(take(1))).events, [1, complete])
  assert.deepEqual(visits, ['first', 'closed'])
  assert.deepEqual(trace(once$).events, [complete])
  const fresh$ = defer(values)
  assert.deepEqual(trace(fresh$).events, [1, 2, complete])
  assert.deepEqual(trace(fresh$).events, [1, 2, complete])
})

test('SRC-01 from reports iterator failure after the successful prefix', () => {
  const failure = new Error('iteration failed')
  function* values() {
    yield 1
    throw failure
  }
  assert.deepEqual(trace(from(values())).events, [1, failure])
})

test('SRC-01 from observes an existing Promise asynchronously and cancellation only stops delivery', async () => {
  let starts = 0
  const pending = new Promise<number>(resolve => {
    starts++
    resolve(7)
  })
  const source$ = from(pending)
  assert.equal(starts, 1)
  const active = trace(source$)
  const cancelled = trace(source$)
  cancelled.connection.unsubscribe()
  assert.deepEqual(active.events, [])
  assert.equal(await pending, 7)
  assert.deepEqual(active.events, [7, complete])
  assert.deepEqual(cancelled.events, [])
  assert.equal(starts, 1)
  const failure = new Error('rejected')
  const rejected = trace(from(Promise.reject(failure)))
  await Promise.resolve()
  assert.deepEqual(rejected.events, [failure])
})

test('SRC-01 from rejects invalid input at construction, defer delivers invalid results as errors', () => {
  // Deliberately exercise the JavaScript boundary outside the typed ObservableInput contract.
  const invalid = undefined as never
  assert.throws(() => from(invalid), TypeError)
  const { events } = trace(defer(() => invalid))
  assert.equal(events.length, 1)
  assert.ok(events[0] instanceof TypeError)
})

test('SRC-01 defer invokes the factory once per connection, including after factory failure', () => {
  const failure = new Error('factory failed')
  let calls = 0
  const source$ = defer(() => {
    if (++calls === 1) throw failure
    return [calls, calls + 1]
  })
  assert.equal(calls, 0)
  assert.deepEqual(trace(source$).events, [failure])
  assert.deepEqual(trace(source$).events, [2, 3, complete])
  assert.equal(calls, 2)
})

test('SRC-01 defer follows the selected source clock and releases each connection independently', () => {
  virtualClock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const failure = new Error('producer failed')
    const selected$ = cold('-a-b-#', undefined, failure)
    const source$ = defer(() => selected$)
    expectObservable(source$, '^--!').toBe('-a')
    expectObservable(source$, '--^').toBe('---a-b-#', undefined, failure)
    expectSubscriptions(selected$.subscriptions).toBe(['^--!', '--^----!'])
  })
})

test('SRC-01 generate checks before projecting, advances after emission and resets per connection', () => {
  const steps: string[] = []
  const source$ = generate({
    initialState: 1,
    condition: n => { steps.push(`check ${n}`); return n < 4 },
    resultSelector: (n: number) => { steps.push(`project ${n}`); return n * 10 },
    iterate: n => { steps.push(`advance ${n}`); return n * 2 }
  }).pipe(tap(value => steps.push(`emit ${value}`)))
  assert.deepEqual(steps, [])
  assert.deepEqual(trace(source$).events, [10, 20, complete])
  assert.deepEqual(steps, [
    'check 1', 'project 1', 'emit 10', 'advance 1',
    'check 2', 'project 2', 'emit 20', 'advance 2', 'check 4'
  ])
  assert.deepEqual(trace(source$).events, [10, 20, complete])
})

test('SRC-01 generate may emit nothing or run without a condition until cancelled', () => {
  let advances = 0
  const iterate = (n: number) => { advances++; return n + 1 }
  assert.deepEqual(trace(generate({ initialState: 0, condition: () => false, iterate })).events, [complete])
  assert.equal(advances, 0)
  const source$ = generate({ initialState: 0, iterate })
  assert.deepEqual(trace(source$.pipe(take(3))).events, [0, 1, 2, complete])
  assert.equal(advances, 2)
})

test('SRC-01 generate propagates failures in the condition, projection and state transition', () => {
  const failure = new Error('generation failed')
  const fail = (): never => { throw failure }
  const options = { initialState: 1, condition: (n: number) => n <= 2, iterate: (n: number) => n + 1 }
  assert.deepEqual(trace(generate({ ...options, condition: fail })).events, [failure])
  assert.deepEqual(trace(generate({ ...options, resultSelector: fail })).events, [failure])
  assert.deepEqual(trace(generate({ ...options, iterate: fail })).events, [1, failure])
})

test('SRC-01 range uses a count with an optional start and restarts for each connection', () => {
  assert.deepEqual(trace(range(3)).events, [0, 1, 2, complete])
  assert.deepEqual(trace(range(5, 0)).events, [complete])
  assert.deepEqual(trace(range(5, -1)).events, [complete])
  const source$ = range(-2, 3)
  assert.deepEqual(trace(source$).events, [-2, -1, 0, complete])
  assert.deepEqual(trace(source$).events, [-2, -1, 0, complete])
})

test('SRC-01 take closes synchronous of, from and range before their natural completion', () => {
  for (const source$ of [of(1, 2, 3), from([1, 2, 3]), range(1, 3)]) {
    const upstream: unknown[] = []
    const observed$ = source$.pipe(tap({
      next: value => upstream.push(value),
      complete: () => upstream.push(complete),
      unsubscribe: () => upstream.push('cancel')
    }))
    assert.deepEqual(trace(observed$.pipe(take(1))).events, [1, complete])
    assert.deepEqual(upstream, [1, 'cancel'])
  }
})

test('SRC-01 scheduled production waits for the clock and supports cancellation before the first value', () => {
  const scheduler = virtualClock()
  let checks = 0
  const generated$ = generate({
    initialState: 1,
    condition: n => { checks++; return n <= 2 },
    iterate: n => n + 1,
    scheduler
  })
  // The scheduler arguments of of, from and range are legacy overloads in RxJS 7.8.2.
  for (const source$ of [of(1, 2, scheduler), from([1, 2], scheduler), range(1, 2, scheduler), generated$]) {
    const cancelled = trace(source$)
    const active = trace(source$)
    cancelled.connection.unsubscribe()
    assert.deepEqual(active.events, [])
    if (source$ === generated$) assert.equal(checks, 0)
    scheduler.flush()
    assert.deepEqual(cancelled.events, [])
    assert.deepEqual(active.events, [1, 2, complete])
  }
  assert.equal(checks, 3)
})

test('SRC-01 zero-count range completes synchronously even when given a virtual scheduler', () => {
  const scheduler = virtualClock()
  assert.deepEqual(trace(range(1, 0, scheduler)).events, [complete])
  const empty = trace(of(scheduler))
  assert.deepEqual(empty.events, [])
  scheduler.flush()
  assert.deepEqual(empty.events, [complete])
})
