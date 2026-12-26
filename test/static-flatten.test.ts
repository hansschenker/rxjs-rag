import assert from 'node:assert/strict'
import { test } from 'node:test'
import { EMPTY, NEVER, Subject, concat, defer, finalize, merge, of, take, throwError } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { complete, trace } from './source-trace.ts'

const virtualClock = () => new TestScheduler((actual, expected) => assert.deepEqual(actual, expected))

test('SRC-04 merge allows overlap, forwards each occurrence and waits for the last completion', () => {
  virtualClock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const first = cold('--a---c--|')
    const second = cold('-a--b|')
    expectObservable(merge(first, second)).toBe('-aa-b-c--|')
    expectSubscriptions(first.subscriptions).toBe('^--------!')
    expectSubscriptions(second.subscriptions).toBe('^----!')
  })
})

test('SRC-04 merge admits waiting inputs in argument order when any slot opens', () => {
  virtualClock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const first = cold('------a-|')
    const second = cold('-b|')
    const third = cold('-c|')
    const fourth = cold('-d|')
    expectObservable(merge(first, second, third, fourth, 2)).toBe('-b-c-da-|')
    expectSubscriptions(first.subscriptions).toBe('^-------!')
    expectSubscriptions(second.subscriptions).toBe('^-!')
    expectSubscriptions(third.subscriptions).toBe('--^-!')
    expectSubscriptions(fourth.subscriptions).toBe('----^-!')
  })
})

test('SRC-04 merge with no positive capacity keeps multiple inputs waiting until cancellation', () => {
  let starts = 0
  const input = defer(() => of(++starts))
  for (const limit of [0, -1, Number.NaN]) {
    const { events, connection } = trace(merge(input, input, limit))
    assert.equal(starts, 0)
    assert.equal(connection.closed, false)
    connection.unsubscribe()
    assert.deepEqual(events, [])
  }
})

test('SRC-04 merge compares the active count directly with a fractional limit in 7.8.2', () => {
  const a = new Subject<number>()
  const b = new Subject<number>()
  const c = new Subject<number>()
  const { connection } = trace(merge(a, b, c, 1.5))
  const active = () => [a.observed, b.observed, c.observed]
  assert.deepEqual(active(), [true, true, false])
  a.complete()
  assert.deepEqual(active(), [false, true, true])
  connection.unsubscribe()
  assert.deepEqual(active(), [false, false, false])
})

test('SRC-04 merge errors immediately, tears down its sibling and never admits the queued input', () => {
  virtualClock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const active = cold('-a---b|')
    const failure = cold('--#')
    const queued = cold('c|')
    expectObservable(merge(active, failure, queued, 2)).toBe('-a#')
    expectSubscriptions(active.subscriptions).toBe('^-!')
    expectSubscriptions(failure.subscriptions).toBe('^-!')
    expectSubscriptions(queued.subscriptions).toBe([])
  })
})

test('SRC-04 merge cancellation closes both active inputs silently and discards the queue', () => {
  virtualClock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const a = cold('-a---|')
    const b = cold('--b---|')
    const c = cold('c|')
    expectObservable(merge(a, b, c, 2), '---!').toBe('-ab')
    expectSubscriptions(a.subscriptions).toBe('^--!')
    expectSubscriptions(b.subscriptions).toBe('^--!')
    expectSubscriptions(c.subscriptions).toBe([])
  })
})

test('SRC-04 concat skips empty inputs and waits for completion before the next connection', () => {
  virtualClock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const first = cold('-a--|')
    const empty = cold('--|')
    const last = cold('-b|')
    expectObservable(concat(first, empty, last)).toBe('-a-----b|')
    expectSubscriptions(first.subscriptions).toBe('^---!')
    expectSubscriptions(empty.subscriptions).toBe('----^-!')
    expectSubscriptions(last.subscriptions).toBe('------^-!')
  })
})

test('SRC-04 concat cannot advance past a branch that stays open', () => {
  let starts = 0
  const { events, connection } = trace(concat(of(1), NEVER, defer(() => of(++starts))))
  assert.equal(connection.closed, false)
  connection.unsubscribe()
  assert.deepEqual(events, [1])
  assert.equal(starts, 0)
})

test('SRC-04 concat forwards an error without advancing to the next input', () => {
  virtualClock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const first = cold('---|')
    const second = cold('-a-#')
    const third = cold('b|')
    expectObservable(concat(first, second, third)).toBe('----a-#')
    expectSubscriptions(first.subscriptions).toBe('^--!')
    expectSubscriptions(second.subscriptions).toBe('---^--!')
    expectSubscriptions(third.subscriptions).toBe([])
  })
})

test('SRC-04 concat and merge with one slot miss earlier events on a live, non-replaying input', () => {
  virtualClock().run(({ cold, hot, expectObservable, expectSubscriptions }) => {
    const first = cold('-a--|')
    const live = hot('--x--y--|')
    expectObservable(concat(first, live)).toBe('-a---y--|')
    expectObservable(merge(first, live, 1)).toBe('-a---y--|')
    expectObservable(merge(first, live)).toBe('-ax--y--|')
    expectSubscriptions(live.subscriptions).toBe(['^-------!', '----^---!', '----^---!'])
  })
})

test('SRC-04 concat closes the active branch on cancellation without connecting the next', () => {
  virtualClock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const a = cold('--a---|')
    const b = cold('b|')
    expectObservable(concat(a, b), '----!').toBe('--a')
    expectSubscriptions(a.subscriptions).toBe('^---!')
    expectSubscriptions(b.subscriptions).toBe([])
  })
})

test('SRC-04 concat connects to a queued branch only after the earlier teardown', () => {
  const log: string[] = []
  const first = new Subject<number>()
  const a = first.pipe(finalize(() => log.push('release A')))
  const b = defer(() => {
    log.push('start B')
    return of(2)
  })
  const { events } = trace(concat(a, b))
  assert.deepEqual(log, [])
  first.complete()
  assert.deepEqual(log, ['release A', 'start B'])
  assert.deepEqual(events, [2, complete])
})

test('SRC-04 merge and concat complete empty, but only merge bypasses scheduling for zero or one input', () => {
  const clock = virtualClock()
  const a = of(1)
  assert.equal(merge(), EMPTY)
  assert.deepEqual(trace(concat()).events, [complete])
  assert.equal(merge(clock), EMPTY)
  assert.equal(merge(a, 0, clock), a)
  assert.deepEqual(trace(merge([1, 2], 0, clock)).events, [1, 2, complete])
  assert.notEqual(concat(a), a)
  const empty = trace(concat(clock))
  const single = trace(concat(a, clock))
  assert.deepEqual(empty.events, [])
  assert.deepEqual(single.events, [])
  clock.flush()
  assert.deepEqual(empty.events, [complete])
  assert.deepEqual(single.events, [1, complete])
})

for (const [name, combine] of [['merge', merge], ['concat', concat]] as const) {
  test(`SRC-04 ${name} treats one array as data and a spread list as separate inputs`, () => {
    let starts = 0
    const a = defer(() => of(++starts))
    const b = of(2)
    const list = [a, b] as const
    assert.deepEqual(trace(combine(list)).events, [a, b, complete])
    assert.equal(starts, 0)
    assert.deepEqual(trace(combine(...list)).events, [1, 2, complete])
    assert.equal(starts, 1)
  })

  test(`SRC-04 ${name} enumerates synchronous inputs in order and adds no sharing`, () => {
    let starts = 0
    const a = defer(() => of(++starts, ++starts))
    const combined = combine(a, a)
    assert.equal(starts, 0)
    assert.deepEqual(trace(combined).events, [1, 2, 3, 4, complete])
    assert.deepEqual(trace(combined).events, [5, 6, 7, 8, complete])
  })

  test(`SRC-04 ${name} stops enumeration on a synchronous error or downstream take(1)`, () => {
    const failure = new Error('first')
    let starts = 0
    const later = defer(() => of(++starts))
    assert.deepEqual(trace(combine(throwError(() => failure), later)).events, [failure])
    assert.deepEqual(trace(combine(of(4, 5), later).pipe(take(1))).events, [4, complete])
    assert.equal(starts, 0)
  })

  test(`SRC-04 ${name} schedules the input list while the connected producer controls its own delivery`, () => {
    const clock = virtualClock()
    const active = new Subject<number>()
    let starts = 0
    const first = defer(() => {
      starts++
      return active
    })
    const second = defer(() => of(++starts))
    const combined = name === 'merge' ? merge(first, second, 1, clock) : concat(first, second, clock)
    const cancelled = trace(combined)
    cancelled.connection.unsubscribe()
    const live = trace(combined)
    assert.equal(starts, 0)
    clock.flush()
    assert.equal(starts, 1)
    active.next(7)
    assert.deepEqual(live.events, [7])
    active.complete()
    assert.deepEqual(live.events, [7, 2, complete])
    assert.deepEqual(cancelled.events, [])
  })
}
