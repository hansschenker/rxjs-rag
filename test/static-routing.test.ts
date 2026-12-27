import assert from 'node:assert/strict'
import { test } from 'node:test'
import { EMPTY, NEVER, Subject, defer, finalize, of, onErrorResumeNext, onErrorResumeNextWith, partition, race, take, throwError } from 'rxjs'
import {
  onErrorResumeNext as resumeOperator,
  partition as partitionOperator,
  race as raceOperator
} from 'rxjs/operators'
import { TestScheduler } from 'rxjs/testing'
import { complete, trace } from './source-trace.ts'

const clock = () => new TestScheduler((actual, expected) => assert.deepEqual(actual, expected))

test('SRC-05 static race without contenders stays open until cancelled', () => {
  for (const result of [race(), race([])]) {
    const { events, connection } = trace(result)
    assert.equal(connection.closed, false)
    connection.unsubscribe()
    assert.deepEqual(events, [])
  }
})

test('SRC-05 static race unwraps one source list and converts a sole input immediately', () => {
  const source = of(1, 2)
  assert.equal(race(source), source)
  assert.equal(race([source]), source)
  assert.deepEqual(trace(race([[1, 2]])).events, [1, 2, complete])
  // A lone array denotes the contenders. With one entry innerFrom runs at
  // construction. With several entries conversion waits for subscription.
  assert.throws(() => race([1]), TypeError)
  assert.ok(trace(race([1, 2])).events[0] instanceof TypeError)
})

test('SRC-05 static race closes earlier contenders before forwarding a synchronous winner and skips later ones', () => {
  const steps: string[] = []
  const earlier = defer(() => {
    steps.push('open')
    return NEVER.pipe(finalize(() => steps.push('close')))
  })
  const later = defer(() => { steps.push('late'); return of('c') })
  const result = race(earlier, of('a', 'b'), later)
  assert.equal(steps.length, 0)
  result.subscribe({ next: value => steps.push(value), complete: () => steps.push('done') })
  assert.deepEqual(steps, ['open', 'close', 'a', 'b', 'done'])
})

test('SRC-05 static race stops admitting inputs on synchronous empty completion or error', () => {
  const failure = new Error('first')
  for (const terminal of [EMPTY, throwError(() => failure)]) {
    const steps: string[] = []
    const earlier = NEVER.pipe(finalize(() => steps.push('close')))
    const later = defer(() => { steps.push('late'); return of('unused') })
    const { events, connection } = trace(race([earlier, terminal, later]))
    assert.deepEqual(events, [terminal === EMPTY ? complete : failure])
    assert.equal(connection.closed, true)
    assert.deepEqual(steps, ['close'])
  }
})

test('SRC-05 static race keeps forwarding the winner through its error after dropping both peers', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const first = cold('----a---|')
    const second = cold('--x--y-#')
    const third = cold('---#')
    expectObservable(race([first, second, third])).toBe('--x--y-#')
    expectSubscriptions(first.subscriptions).toBe('^-!')
    expectSubscriptions(second.subscriptions).toBe('^------!')
    expectSubscriptions(third.subscriptions).toBe('^-!')
  })
})

test('SRC-05 static race propagates completion or error before any value and closes every contender', () => {
  for (const end of ['--|', '--#']) {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const slow = cold('---a|')
      const terminal = cold(end)
      expectObservable(race(slow, terminal)).toBe(end)
      expectSubscriptions(slow.subscriptions).toBe('^-!')
      expectSubscriptions(terminal.subscriptions).toBe('^-!')
    })
  }
})

test('SRC-05 static race follows delivery order when two cold inputs schedule a value in the same frame', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const left = cold('--a-b|')
    const right = cold('--x-y|')
    expectObservable(race(left, right)).toBe('--a-b|')
    expectObservable(race(right, left)).toBe('--x-y|')
    expectSubscriptions(left.subscriptions).toBe(['^----!', '^-!'])
    expectSubscriptions(right.subscriptions).toBe(['^-!', '^----!'])
  })
})

test('SRC-05 static race selects independently for overlapping consumers of live inputs', () => {
  clock().run(({ hot, expectObservable, expectSubscriptions }) => {
    const left = hot('-a---b-|')
    const right = hot('---x--y--|')
    const result = race(left, right)
    expectObservable(result).toBe('-a---b-|')
    expectObservable(result, '--^').toBe('---x--y--|')
    expectSubscriptions(left.subscriptions).toBe(['^------!', '--^!'])
    expectSubscriptions(right.subscriptions).toBe(['^!', '--^------!'])
  })
})

test('SRC-05 static race cancellation closes all remaining inputs before or after selection', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const early = cold('---a---b|')
    const late = cold('----x---|')
    const result = race(early, late)
    expectObservable(result, '^-!').toBe('--')
    expectObservable(result, '^----!').toBe('---a')
    expectSubscriptions(early.subscriptions).toBe(['^-!', '^----!'])
    expectSubscriptions(late.subscriptions).toBe(['^-!', '^--!'])
  })
})

test('SRC-05 static partition creates two lazy views and repeats the source for each subscription', () => {
  let starts = 0
  const calls: number[] = []
  const source = defer(() => { starts++; return of(1, 2, 3) })
  const [even, odd] = partition(source, value => {
    calls.push(value)
    return value % 2 === 0
  })
  assert.equal(starts, 0)
  assert.deepEqual(trace(even).events, [2, complete])
  assert.equal(starts, 1)
  assert.deepEqual(trace(odd).events, [1, 3, complete])
  assert.deepEqual(trace(even).events, [2, complete])
  assert.equal(starts, 3)
  assert.deepEqual(calls, [1, 2, 3, 1, 2, 3, 1, 2, 3])
})

test('SRC-05 static partition uses an array as data and honors thisArg and a fresh index on both sides', () => {
  const context = { limit: 2 }
  const indices: number[] = []
  const [first, rest] = partition(['a', 'b', 'c'], function (this: typeof context, _, index) {
    assert.equal(this, context)
    indices.push(index)
    return index < this.limit
  }, context)
  assert.deepEqual(trace(first).events, ['a', 'b', complete])
  assert.deepEqual(trace(rest).events, ['c', complete])
  assert.deepEqual(indices, [0, 1, 2, 0, 1, 2])
})

test('SRC-05 static partition completes both empty views and rejects invalid input at construction', () => {
  for (const view of partition([], () => true)) assert.deepEqual(trace(view).events, [complete])
  // @ts-expect-error A plain object is not an ObservableInput.
  assert.throws(() => partition({}, () => true), TypeError)
})

test('SRC-05 static partition of a single-use iterator can exhaust it before the second view connects', () => {
  const [even, odd] = partition([1, 2, 3].values(), value => value % 2 === 0)
  assert.deepEqual(trace(even).events, [2, complete])
  assert.deepEqual(trace(odd).events, [complete])
})

test('SRC-05 static partition can drop or duplicate a live value when subscription indices differ', () => {
  clock().run(({ hot, expectObservable, expectSubscriptions }) => {
    const source = hot('-a-b-c-d-|')
    const [evenIndex, oddIndex] = partition(source, (_, index) => index % 2 === 0)
    // b has indices 1 and 0, c has indices 2 and 1.
    expectObservable(evenIndex).toBe('-a---c---|')
    expectObservable(oddIndex, '--^').toBe('-----c---|')
    expectSubscriptions(source.subscriptions).toBe(['^--------!', '--^------!'])
  })
})

test('SRC-05 static partition detaches only the view whose consumer stops early', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const source = cold('-a-b-c-d-|')
    const [evenIndex, oddIndex] = partition(source, (_, index) => index % 2 === 0)
    expectObservable(evenIndex.pipe(take(1))).toBe('-(a|)')
    expectObservable(oddIndex).toBe('---b---d-|')
    expectSubscriptions(source.subscriptions).toBe(['^!', '^--------!'])
  })
})

test('SRC-05 static partition forwards a live source error to each connected view', () => {
  clock().run(({ hot, expectObservable, expectSubscriptions }) => {
    const source = hot('-a-b-#')
    const [matching, remaining] = partition(source, value => value === 'a')
    expectObservable(matching).toBe('-a---#')
    expectObservable(remaining).toBe('---b-#')
    expectSubscriptions(source.subscriptions).toBe(['^----!', '^----!'])
  })
})

test('SRC-05 static partition isolates a predicate exception to the failing subscription', () => {
  const source = new Subject<number>()
  const failure = new Error('predicate')
  let calls = 0
  const [matching, remaining] = partition(source, () => {
    if (++calls === 1) throw failure
    return false
  })
  const yes = trace(matching)
  const no = trace(remaining)
  source.next(1)
  assert.equal(yes.connection.closed, true)
  assert.equal(no.connection.closed, false)
  source.next(2)
  source.complete()
  assert.deepEqual(yes.events, [failure])
  assert.deepEqual(no.events, [1, 2, complete])
  assert.equal(calls, 3)
})

test('SRC-05 root functions take all inputs directly and the legacy resume alias belongs to the pipeline', () => {
  const primary = of(1)
  const other = of(2)
  assert.deepEqual(trace(race(other)).events, [2, complete])
  assert.deepEqual(trace(primary.pipe(raceOperator(other))).events, [1, complete])

  const even = (value: number) => value % 2 === 0
  const views = partition([1, 2], even)
  const legacyViews = partitionOperator(even)(of(1, 2))
  for (const [pass, reject] of [views, legacyViews]) {
    assert.deepEqual(trace(pass).events, [2, complete])
    assert.deepEqual(trace(reject).events, [1, complete])
  }
  assert.notEqual(partition, partitionOperator)
  assert.equal(resumeOperator, onErrorResumeNextWith)
  assert.notEqual(resumeOperator, onErrorResumeNext)
  assert.deepEqual(trace(onErrorResumeNext(other)).events, [2, complete])
  assert.deepEqual(trace(primary.pipe(resumeOperator(other))).events, [1, 2, complete])
})
