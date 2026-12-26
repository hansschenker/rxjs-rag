import assert from 'node:assert/strict'
import { test } from 'node:test'
import { EMPTY, NEVER, Subject, defer, finalize, of, take, throwError, zip } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { complete, trace } from './source-trace.ts'

const clock = () => new TestScheduler((actual, expected) => assert.deepEqual(actual, expected))

test('SRC-04 static zip with no sources completes without an empty tuple', () => {
  assert.deepEqual(trace(zip()).events, [complete])
  assert.deepEqual(trace(zip([])).events, [complete])
})

test('SRC-04 static zip treats one array as the source list and keeps singleton tuples', () => {
  const values = [1, 2]
  assert.deepEqual(trace(zip([values])).events, [[1], [2], complete])
  assert.deepEqual(trace(zip(of(values))).events, [[[1, 2]], complete])
  // The rest overload accepts a single array as an input, but runtime
  // argument normalization interprets it as the list of sources.
  const invalid = zip([1, 2])
  assert.ok(trace(invalid).events[0] instanceof TypeError)
})

test('SRC-04 static zip accepts a list or an array, preserving positional order across three inputs', () => {
  const first = of(1, 2, 3)
  const second = ['a', 'b']
  const third = new Set([true, false])
  const expected = [[1, 'a', true], [2, 'b', false], complete]
  assert.deepEqual(trace(zip(first, second, third)).events, expected)
  assert.deepEqual(trace(zip([first, second, third])).events, expected)
})

test('SRC-04 static zip rejects a plain dictionary on subscription', () => {
  // @ts-expect-error No keyed-source overload in RxJS 7.8.2.
  const invalid = zip({ left: of(1), right: of('a') })
  const { events, connection } = trace(invalid)
  assert.equal(events.length, 1)
  assert.ok(events[0] instanceof TypeError)
  assert.equal(connection.closed, true)
})

test('SRC-04 static zip spreads a complete tuple into the selector in either argument form', () => {
  const format = (n: number, text: string) => text + n
  assert.deepEqual(trace(zip([of(1, 2), of('a', 'b')], format)).events, ['a1', 'b2', complete])
  assert.deepEqual(trace(zip(of(1, 2), of('a', 'b'), format)).events, ['a1', 'b2', complete])
})

test('SRC-04 static zip connects in order and skips later inputs after synchronous completion or error', () => {
  for (const first of [EMPTY, throwError(() => 'failure')]) {
    const steps: string[] = []
    const earlier = defer(() => {
      steps.push('open')
      return NEVER.pipe(finalize(() => steps.push('close')))
    })
    const later = defer(() => { steps.push('late'); return of(1) })
    const { events } = trace(zip(earlier, first, later))
    assert.deepEqual(events, [first === EMPTY ? complete : 'failure'])
    assert.deepEqual(steps, ['open', 'close'])
  }
})

test('SRC-04 static zip drains a completed queue and closes a still-active peer after the final pair', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const fast = cold('-ab|')
    const slow = cold('-----x---y---z|')
    expectObservable(zip(fast, slow)).toBe('-----p---(q|)', { p: ['a', 'x'], q: ['b', 'y'] })
    expectSubscriptions(fast.subscriptions).toBe('^--!')
    expectSubscriptions(slow.subscriptions).toBe('^--------!')
  })
})

test('SRC-04 static zip of one buffered value and a silent peer waits until cancellation', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const full = cold('-a|')
    const silent = cold('---------')
    expectObservable(zip(full, silent), '^-----!').toBe('------')
    expectSubscriptions(full.subscriptions).toBe('^-!')
    expectSubscriptions(silent.subscriptions).toBe('^-----!')
  })
})

test('SRC-04 static zip drops unmatched values and tears down peers on error', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const left = cold('-ab-c-----|')
    const right = cold('---x--#')
    expectObservable(zip(left, right)).toBe('---p--#', { p: ['a', 'x'] })
    expectSubscriptions(left.subscriptions).toBe('^-----!')
    expectSubscriptions(right.subscriptions).toBe('^-----!')
  })
})

test('SRC-04 static zip creates separate queues for overlapping consumers of live sources', () => {
  clock().run(({ hot, expectObservable, expectSubscriptions }) => {
    const left = hot('-a--b--c----|')
    const right = hot('---x--y--z--|')
    const pairs = zip(left, right)
    expectObservable(pairs, '^-------!').toBe('---p--q', { p: ['a', 'x'], q: ['b', 'y'] })
    expectObservable(pairs, '--^-------!').toBe('----r--s', { r: ['b', 'x'], s: ['c', 'y'] })
    expectSubscriptions(left.subscriptions).toBe(['^-------!', '--^-------!'])
    expectSubscriptions(right.subscriptions).toBe(['^-------!', '--^-------!'])
  })
})

test('SRC-04 static zip selector failure closes both connected inputs', () => {
  const a = new Subject<number>()
  const b = new Subject<number>()
  const failure = new Error('selector')
  const { events } = trace(zip(a, b, (_a: number, _b: number) => { throw failure }))
  a.next(1)
  assert.deepEqual(events, [])
  b.next(2)
  assert.deepEqual(events, [failure])
  assert.equal(a.observed, false)
  assert.equal(b.observed, false)
})

test('SRC-04 static zip take(1) cancels synchronous iteration after one pair', () => {
  const steps: string[] = []
  function* letters() {
    try {
      steps.push('first')
      yield 'A'
      steps.push('second')
      yield 'B'
    } finally {
      steps.push('release')
    }
  }
  const first = zip(of(1, 2), letters()).pipe(take(1))
  assert.deepEqual(trace(first).events, [[1, 'A'], complete])
  assert.deepEqual(steps, ['first', 'release'])
})

// Each pair is removed before the selector runs. Reentering the handler
// can therefore deliver a second pair before the first selector returns.
test('SRC-04 static zip 7.8.2 reentrant selection can reverse delivery of two FIFO pairs', () => {
  const left = new Subject<number>()
  const right = new Subject<string>()
  const { events } = trace(zip(left, right, (n, text) => {
    if (n === 1) right.next('B')
    return [n, text]
  }))
  left.next(1)
  left.next(2)
  right.next('A')
  left.complete()
  assert.deepEqual(events, [[2, 'B'], [1, 'A'], complete])
  assert.equal(right.observed, false)
})

test('SRC-04 static zip 7.8.2 nested delivery can drain a completed input and suppress the outer result', () => {
  const right = new Subject<string>()
  const selected: number[] = []
  const { events } = trace(zip(of(1, 2), right, (n, text) => {
    selected.push(n)
    if (n === 1) right.next('B')
    return [n, text]
  }))
  right.next('A')
  assert.deepEqual(selected, [1, 2])
  assert.deepEqual(events, [[2, 'B'], complete])
  assert.equal(right.observed, false)
})
