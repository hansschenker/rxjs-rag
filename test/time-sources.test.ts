import assert from 'node:assert/strict'
import { test } from 'node:test'
import { interval, queueScheduler, take, tap, timer, type SchedulerLike } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { complete, trace } from './source-trace.ts'

const virtualClock = () => new TestScheduler((actual, expected) => assert.deepEqual(actual, expected))
const ticks = { a: 0, b: 1, c: 2 }

test('SRC-03 interval waits one period and behaves like timer(period, period)', () => {
  virtualClock().run(({ expectObservable }) => {
    // The default asyncScheduler uses the virtual clock inside run().
    expectObservable(interval(3), '^---------!').toBe('---a--b--c', ticks)
    expectObservable(timer(3, 3), '^---------!').toBe('---a--b--c', ticks)
    expectObservable(timer(0, 3), '^-------!').toBe('a--b--c', ticks)
  })
})

test('SRC-03 interval defaults to a scheduled zero period and clamps a negative period to zero', () => {
  virtualClock().run(({ flush }) => {
    const traces = [interval(), interval(0), interval(-3)].map(source$ => trace(source$.pipe(take(3))))
    for (const { events } of traces) assert.deepEqual(events, [])
    flush()
    for (const { events } of traces) assert.deepEqual(events, [0, 1, 2, complete])
  })
})

test('SRC-03 interval and timer can deliver synchronously at zero delay on queueScheduler', () => {
  assert.deepEqual(trace(timer(0, queueScheduler)).events, [0, complete])
  assert.deepEqual(trace(interval(0, queueScheduler).pipe(take(3))).events, [0, 1, 2, complete])
})

test('SRC-03 timer emits zero and completes in the same frame without a repeat period', () => {
  const clock = virtualClock()
  clock.run(({ expectObservable }) => {
    expectObservable(timer(4)).toBe('----(a|)', ticks)
    expectObservable(timer(4, clock)).toBe('----(a|)', ticks)
    // The overload with an explicit undefined placeholder is deprecated in 7.8.2.
    expectObservable(timer(4, undefined, clock)).toBe('----(a|)', ticks)
    expectObservable(timer(4, -1, clock)).toBe('----(a|)', ticks)
  })
})

test('SRC-03 timer separates the first due time from a positive or zero repeat period', () => {
  const clock = virtualClock()
  clock.run(({ expectObservable }) => {
    expectObservable(timer(2, 4, clock), '^----------!').toBe('--a---b---c', ticks)
    expectObservable(timer(2, 0, clock).pipe(take(3))).toBe('--(abc|)', ticks)
  })
})

test('SRC-03 timer clamps negative due times without changing the repeat policy', () => {
  const clock = virtualClock()
  const once = trace(timer(-2, clock))
  const repeating = trace(timer(-2, 3, clock).pipe(take(2)))
  assert.deepEqual(once.events, [])
  assert.deepEqual(repeating.events, [])
  clock.flush()
  assert.deepEqual(once.events, [0, complete])
  assert.deepEqual(repeating.events, [0, 1, complete])
  assert.equal(clock.now(), 3)
})

test('SRC-03 timer computes a valid Date against scheduler.now() on each connection', () => {
  const clock = virtualClock()
  const absolute$ = timer(new Date(6), clock)
  const relative$ = timer(6, clock)
  clock.run(({ expectObservable }) => {
    expectObservable(absolute$).toBe('------(a|)', ticks)
    expectObservable(absolute$, '--^').toBe('------(a|)', ticks)
    expectObservable(relative$, '--^').toBe('--------(a|)', ticks)
    expectObservable(absolute$, '---------^').toBe('---------(a|)', ticks)
  })
})

test('SRC-03 a late connection to a periodic Date timer starts at zero without replay or catch-up', () => {
  const clock = virtualClock()
  const source$ = timer(new Date(3), 4, clock)
  clock.run(({ expectObservable }) => {
    expectObservable(source$, '^-----------!').toBe('---a---b---c', ticks)
    expectObservable(source$, '--------^----!').toBe('--------a---b', ticks)
  })
})

for (const name of ['interval', 'timer'] as const) {
  test(`SRC-03 ${name} has independent counters and silent cancellation for overlapping connections`, () => {
    const clock = virtualClock()
    const source$ = name === 'interval' ? interval(3, clock) : timer(3, 3, clock)
    const closedAt: number[] = []
    const observed$ = source$.pipe(tap({ unsubscribe: () => closedAt.push(clock.now()) }))
    clock.run(({ expectObservable }) => {
      expectObservable(observed$, '^------!').toBe('---a--b', ticks)
      expectObservable(observed$, '--^---------!').toBe('-----a--b--c', ticks)
    })
    assert.deepEqual(closedAt, [7, 12])
    // A pending action at 14 would advance the clock even if delivery were suppressed.
    assert.equal(clock.now(), 12)
  })
}

test('SRC-03 cancelling before the first tick removes the scheduled work without a terminal signal', () => {
  const clock = virtualClock()
  const sources = [interval(4, clock), timer(4, clock), timer(4, 2, clock)]
  clock.flush()
  assert.equal(clock.now(), 0)
  const traces = sources.map(trace)
  clock.schedule(() => {
    for (const { connection } of traces) connection.unsubscribe()
  }, 2)
  clock.flush()
  assert.equal(clock.now(), 2)
  for (const { events } of traces) assert.deepEqual(events, [])
})

test('SRC-03 take completes its consumer and cancels the still-repeating source during delivery', () => {
  const clock = virtualClock()
  const upstream: unknown[] = []
  const source$ = timer(2, 3, clock).pipe(tap({
    next: n => upstream.push([clock.now(), n]),
    complete: () => upstream.push(complete),
    unsubscribe: () => upstream.push('cancel')
  }))
  const { events } = trace(source$.pipe(take(2)))
  clock.flush()
  assert.deepEqual(events, [0, 1, complete])
  assert.deepEqual(upstream, [[2, 0], [5, 1], 'cancel'])
  assert.equal(clock.now(), 5)
})

test('SRC-03 a synchronous failure to schedule the first tick reaches the subscribing observer', () => {
  const failure = new Error('scheduler unavailable')
  const scheduler: SchedulerLike = {
    now: () => 0,
    schedule: () => { throw failure }
  }
  for (const source$ of [timer(4, scheduler), interval(4, scheduler)]) {
    const { events, connection } = trace(source$)
    assert.deepEqual(events, [failure])
    assert.equal(connection.closed, true)
  }
})

test('SRC-03 timer asks the scheduler for the current time only to resolve an absolute deadline', () => {
  const clock = virtualClock()
  const failure = new Error('clock unavailable')
  const scheduler: SchedulerLike = {
    now: () => { throw failure },
    schedule: clock.schedule.bind(clock)
  }
  const absolute = trace(timer(new Date(4), scheduler))
  const relative = trace(timer(4, scheduler))
  assert.deepEqual(absolute.events, [failure])
  assert.deepEqual(relative.events, [])
  clock.flush()
  assert.deepEqual(relative.events, [0, complete])
})
