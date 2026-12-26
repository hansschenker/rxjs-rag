import assert from 'node:assert/strict'
import { test } from 'node:test'
import {
  EMPTY, NEVER, Observable, Subject, combineLatest, defer, finalize, forkJoin,
  of, take, throwError
} from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { complete, trace } from './source-trace.ts'

const virtualClock = () => new TestScheduler((actual, expected) => assert.deepEqual(actual, expected))

test('SRC-04 combineLatest waits for readiness, keeps the completed input and emits on each remaining update', () => {
  virtualClock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const left = cold(' -a-b--c-|')
    const right = cold('----x----y-|')
    expectObservable(combineLatest([left, right])).toBe('----p-q--r-|', {
      p: ['b', 'x'], q: ['c', 'x'], r: ['c', 'y']
    })
    expectSubscriptions(left.subscriptions).toBe('^-------!')
    expectSubscriptions(right.subscriptions).toBe('^----------!')
  })
})

test('SRC-04 forkJoin waits for every completion and emits the last values once in input order', () => {
  virtualClock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const left = cold(' -a-b--c-|')
    const right = cold('----x----y-|')
    expectObservable(forkJoin([right, left])).toBe('-----------(r|)', { r: ['y', 'c'] })
    expectSubscriptions(left.subscriptions).toBe('^-------!')
    expectSubscriptions(right.subscriptions).toBe('^----------!')
  })
})

test('SRC-04 combineLatest cannot emit after an empty input but still waits for its peer in 7.8.2', () => {
  virtualClock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const empty = cold('---|')
    const peer = cold(' -a---b--|')
    expectObservable(combineLatest([peer, empty])).toBe('--------|')
    expectSubscriptions(empty.subscriptions).toBe('^--!')
    expectSubscriptions(peer.subscriptions).toBe('^-------!')
  })
  const pending = trace(combineLatest([EMPTY, NEVER]))
  assert.deepEqual(pending.events, [])
  assert.equal(pending.connection.closed, false)
  pending.connection.unsubscribe()
})

test('SRC-04 forkJoin completes without a value on empty completion and disconnects a nonterminating peer', () => {
  virtualClock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const empty = cold('---|')
    const peer = cold(' -a---b--')
    expectObservable(forkJoin([peer, empty])).toBe('---|')
    expectSubscriptions(empty.subscriptions).toBe('^--!')
    expectSubscriptions(peer.subscriptions).toBe('^--!')
  })
  assert.deepEqual(trace(forkJoin([NEVER, EMPTY])).events, [complete])
})

test('SRC-04 forkJoin needs completion even if every slot already has a value', () => {
  const left = new Subject<number>()
  const joined = trace(forkJoin([left, of(4)]))
  left.next(1)
  left.next(2)
  assert.deepEqual(joined.events, [])
  assert.equal(joined.connection.closed, false)
  left.complete()
  assert.deepEqual(joined.events, [[2, 4], complete])
})

test('SRC-04 combineLatest delivers fresh shallow snapshots and counts repeated undefined values', () => {
  const payload = { value: 1 }
  const snapshots: unknown[][] = []
  combineLatest([of(payload), of(undefined, undefined)]).subscribe(pair => snapshots.push(pair))
  assert.deepEqual(snapshots, [[payload, undefined], [payload, undefined]])
  assert.notEqual(snapshots[0], snapshots[1])
  assert.equal(snapshots[1][0], payload)
})

test('SRC-04 static single-input and no-input calls preserve the requested container shape', () => {
  for (const empty of [combineLatest([]), combineLatest({}), forkJoin([]), forkJoin({})]) {
    assert.deepEqual(trace(empty).events, [complete])
  }
  assert.deepEqual(trace(combineLatest([of(1, 2)])).events, [[1], [2], complete])
  assert.deepEqual(trace(forkJoin([of(1, 2)])).events, [[2], complete])
  assert.deepEqual(trace(forkJoin({ reading: of(undefined) })).events, [{ reading: undefined }, complete])
})

test('SRC-04 synchronous input order overwrites earlier values before the last source connects', () => {
  const inputs = { a: of(1, 2), b: of(3, 4) }
  assert.deepEqual(trace(combineLatest(inputs)).events, [{ a: 2, b: 3 }, { a: 2, b: 4 }, complete])
  assert.deepEqual(trace(forkJoin(inputs)).events, [{ a: 2, b: 4 }, complete])
  assert.deepEqual(trace(combineLatest([inputs.b, inputs.a])).events, [[4, 1], [4, 2], complete])
})

test('SRC-04 array and deprecated positional overloads spread selector arguments in input order', () => {
  const first = of(1, 2)
  const second = of(3, 4)
  const label = (a: number, b: number) => 10 * a + b
  for (const source$ of [combineLatest([first, second], label), combineLatest(first, second, label)]) {
    assert.deepEqual(trace(source$).events, [23, 24, complete])
  }
  for (const source$ of [forkJoin([first, second], label), forkJoin(first, second, label)]) {
    assert.deepEqual(trace(source$).events, [24, complete])
  }
})

test('SRC-04 combineLatest take closes all inputs on the first complete tuple', () => {
  virtualClock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const left = cold(' -a---b--|')
    const right = cold('---x--y-|')
    expectObservable(combineLatest([left, right]).pipe(take(1))).toBe('---(p|)', { p: ['a', 'x'] })
    expectSubscriptions(left.subscriptions).toBe('^--!')
    expectSubscriptions(right.subscriptions).toBe('^--!')
  })
})

test('SRC-04 combineLatest deprecated scheduler defers the empty case and can cancel before connection', () => {
  const clock = virtualClock()
  let started = 0
  const input$ = defer(() => of(++started))
  const cancelled = trace(combineLatest([input$], clock))
  const empty = trace(combineLatest([], clock))
  assert.deepEqual(empty.events, [])
  assert.equal(started, 0)
  cancelled.connection.unsubscribe()
  clock.flush()
  assert.equal(started, 0)
  assert.deepEqual(cancelled.events, [])
  assert.deepEqual(empty.events, [complete])
})

test('SRC-04 combineLatest scheduled array inputs interleave individual reads', () => {
  const clock = virtualClock()
  const inputs = [[1, 2], [3, 4]]
  assert.deepEqual(trace(combineLatest(inputs)).events, [[2, 3], [2, 4], complete])
  const scheduled = trace(combineLatest(inputs, clock))
  assert.deepEqual(scheduled.events, [])
  clock.flush()
  assert.deepEqual(scheduled.events, [[1, 3], [2, 3], [2, 4], complete])
})

test('SRC-04 forkJoin accepts nullish arguments in the 7.8.2 declarations but reports input errors on connection', () => {
  for (const input of [null, undefined]) {
    const { events, connection } = trace(forkJoin(input))
    assert.equal(events.length, 1)
    assert.ok(events[0] instanceof TypeError)
    assert.equal(connection.closed, true)
  }
})

for (const name of ['combineLatest', 'forkJoin'] as const) {
  const coordinate = (inputs: Observable<number>[]) =>
    name === 'combineLatest' ? combineLatest(inputs) : forkJoin(inputs)

  test(`SRC-04 ${name} owns separate subscriptions for each consumer and cancels silently`, () => {
    let starts = 0
    let stops = 0
    const input$ = new Observable<number>(() => {
      starts++
      return () => { stops++ }
    })
    const result$ = coordinate([input$, input$])
    assert.equal(starts, 0)
    const a = trace(result$)
    const b = trace(result$)
    assert.equal(starts, 4)
    a.connection.unsubscribe()
    assert.equal(stops, 2)
    assert.equal(b.connection.closed, false)
    b.connection.unsubscribe()
    assert.equal(stops, 4)
    assert.deepEqual(a.events, [])
    assert.deepEqual(b.events, [])
  })

  test(`SRC-04 ${name} propagates an input error immediately and cancels its active peer`, () => {
    virtualClock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const left = cold<number>('-a----b--|', { a: 1, b: 2 })
      const right = cold<number>('---x-#', { x: 3 })
      const output = expectObservable(coordinate([left, right]))
      if (name === 'combineLatest') output.toBe('---p-#', { p: [1, 3] })
      else output.toBe('-----#')
      expectSubscriptions(left.subscriptions).toBe('^----!')
      expectSubscriptions(right.subscriptions).toBe('^----!')
    })
  })

  test(`SRC-04 ${name} sends a selector exception to the observer and releases the inputs`, () => {
    const failure = new Error('selector')
    const closed: number[] = []
    const first = of(1).pipe(finalize(() => closed.push(1)))
    const second = of(2).pipe(finalize(() => closed.push(2)))
    const select = (_first: number, _second: number) => { throw failure }
    const output$ = name === 'combineLatest'
      ? combineLatest([first, second], select)
      : forkJoin([first, second], select)
    assert.deepEqual(trace(output$).events, [failure])
    assert.deepEqual(closed, [1, 2])
  })

  test(`SRC-04 ${name} can enter later setup with a closed subscriber after synchronous termination`, () => {
    const failure = new Error('first input')
    const initial = [throwError(() => failure), ...(name === 'forkJoin' ? [EMPTY] : [])]
    for (const first of initial) {
      const events: unknown[] = []
      const later = new Observable<number>(subscriber => {
        events.push(['setup', subscriber.closed])
        subscriber.next(2)
        return () => events.push('teardown')
      })
      coordinate([first, later]).subscribe({
        next: value => events.push(value),
        error: error => events.push(error),
        complete: () => events.push(complete)
      })
      assert.deepEqual(events, [first === EMPTY ? complete : failure, ['setup', true], 'teardown'])
    }
  })
}
