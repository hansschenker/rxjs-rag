import assert from 'node:assert/strict'
import { test } from 'node:test'
import { setImmediate as afterMicrotasks } from 'node:timers/promises'
import {
  Observable, Subscription, of, queueScheduler, scheduled, take,
  type SchedulerAction, type SchedulerLike
} from 'rxjs'
import { complete, trace } from './source-trace.ts'

// Run just one zero-delay action at a time. Flushing a whole virtual frame
// could keep pulling an async iterator before its first Promise can resolve.
function manualClock() {
  const jobs: (() => void)[] = []
  const clock: SchedulerLike = {
    now: () => 0,
    schedule<T>(work: (this: SchedulerAction<T>, state?: T) => void, delay = 0, state?: T) {
      const action: SchedulerAction<T> = Object.assign(new Subscription(), {
        schedule(next?: T, wait = 0) {
          assert.equal(wait, 0)
          jobs.push(() => {
            if (!action.closed) work.call(action, next)
          })
          return action
        }
      })
      return action.schedule(state, delay)
    }
  }
  const step = () => {
    const run = jobs.shift()
    assert.ok(run, 'expected a scheduled action')
    run()
  }
  return { clock, step }
}

test('SRC-03 scheduled rejects unsupported input during construction', () => {
  const { clock } = manualClock()
  for (const input of [null, undefined, {}]) {
    // Outside the typed ObservableInput contract.
    assert.throws(() => scheduled(input as never, clock), TypeError)
  }
})

test('SRC-03 scheduled checks interop Observable before array-like, then Promise before async iterator', async () => {
  const input = Object.assign(of('observable'), { 0: 'array', length: 1 })
  assert.deepEqual(trace(scheduled(input, queueScheduler)).events, ['observable', complete])
  const promise = Object.assign(Promise.resolve('promise'), {
    async *[Symbol.asyncIterator]() { yield 'async' }
  })
  const { clock, step } = manualClock()
  const { events } = trace(scheduled(promise, clock))
  step()
  await promise
  step()
  step()
  assert.deepEqual(events, ['promise', complete])
  const arrayLike = Object.assign(promise, { 0: 'array', length: 1 })
  const array = trace(scheduled(arrayLike, clock))
  step()
  step()
  assert.deepEqual(array.events, ['array', complete])
})

test('SRC-03 scheduled reads one array item per action and completes on a separate action', () => {
  const { clock, step } = manualClock()
  const values = [1, 2]
  const source$ = scheduled(values, clock)
  const { events } = trace(source$)
  assert.deepEqual(events, [])
  step()
  assert.deepEqual(events, [1])
  values[1] = 3
  step()
  assert.deepEqual(events, [1, 3])
  step()
  assert.deepEqual(events, [1, 3, complete])
  const empty = trace(scheduled([], clock))
  assert.deepEqual(empty.events, [])
  step()
  assert.deepEqual(empty.events, [complete])
})

test('SRC-03 scheduled cancellation between array actions prevents another read', () => {
  const { clock, step } = manualClock()
  let reads = 0
  const input = { length: 2, 0: 10, get 1() { return ++reads } }
  const { events, connection } = trace(scheduled(input, clock))
  step()
  connection.unsubscribe()
  step()
  assert.deepEqual(events, [10])
  assert.equal(reads, 0)
})

test('SRC-03 scheduled separates Observable activation, producer teardown and queued delivery', () => {
  const { clock, step } = manualClock()
  const activity: string[] = []
  const input$ = new Observable<number>(subscriber => {
    activity.push('start')
    subscriber.next(1)
    subscriber.complete()
    return () => activity.push('stop')
  })
  const source$ = scheduled(input$, clock)
  const cancelled = trace(source$)
  cancelled.connection.unsubscribe()
  step()
  assert.deepEqual(activity, [])
  const first = trace(source$)
  step()
  assert.deepEqual(activity, ['start', 'stop'])
  assert.deepEqual(first.events, [])
  step()
  assert.deepEqual(first.events, [1])
  step()
  assert.deepEqual(first.events, [1, complete])
  const second = trace(source$)
  step()
  second.connection.unsubscribe()
  step()
  step()
  assert.deepEqual(activity, ['start', 'stop', 'start', 'stop'])
  assert.deepEqual(second.events, [])
})

test('SRC-03 scheduled closes an active Observable and drops its queued notifications on unsubscribe', () => {
  const { clock, step } = manualClock()
  let stops = 0
  const input$ = new Observable<number>(subscriber => {
    subscriber.next(1)
    return () => stops++
  })
  const { events, connection } = trace(scheduled(input$, clock))
  step()
  assert.equal(stops, 0)
  connection.unsubscribe()
  assert.equal(stops, 1)
  step()
  assert.deepEqual(events, [])
})

test('SRC-03 scheduled delivers an Observable error after the queued prefix', () => {
  const { clock, step } = manualClock()
  const failure = new Error('source failed')
  const source$ = new Observable<number>(subscriber => {
    subscriber.next(1)
    subscriber.error(failure)
  })
  const { events } = trace(scheduled(source$, clock))
  step()
  assert.deepEqual(events, [])
  step()
  assert.deepEqual(events, [1])
  step()
  assert.deepEqual(events, [1, failure])
})

test('SRC-03 scheduled does not defer an existing Promise executor or cancel its work', async () => {
  const { clock, step } = manualClock()
  const starts: ((value: number) => void)[] = []
  const input = new Promise<number>(resolve => starts.push(resolve))
  const source$ = scheduled(input, clock)
  assert.equal(starts.length, 1)
  const cancelled = trace(source$)
  const active = trace(source$)
  step()
  step()
  cancelled.connection.unsubscribe()
  starts[0](7)
  assert.equal(await input, 7)
  assert.deepEqual(active.events, [])
  step()
  assert.deepEqual(active.events, [7])
  step()
  assert.deepEqual(active.events, [7, complete])
  assert.deepEqual(cancelled.events, [])
  assert.equal(starts.length, 1)
})

test('SRC-03 scheduled queues a Promise rejection after attaching a handler', async () => {
  const { clock, step } = manualClock()
  const failure = new Error('rejected')
  const { events } = trace(scheduled(Promise.reject(failure), clock))
  step()
  await Promise.resolve()
  assert.deepEqual(events, [])
  step()
  assert.deepEqual(events, [failure])
})

test('SRC-03 scheduled prefers iteration over a reader, creates the iterator before pulling and closes it on take', () => {
  const { clock, step } = manualClock()
  const activity: string[] = []
  function* values() {
    try {
      activity.push('pull')
      yield 1
      activity.push('second')
      yield 2
    } finally {
      activity.push('close')
    }
  }
  const input = {
    [Symbol.iterator]() { activity.push('open'); return values() },
    getReader() { return assert.fail('unexpected reader') }
  }
  const { events } = trace(scheduled(input, clock).pipe(take(1)))
  assert.deepEqual(activity, [])
  step()
  assert.deepEqual(activity, ['open'])
  step()
  assert.deepEqual(events, [1, complete])
  assert.deepEqual(activity, ['open', 'pull', 'close'])
})

test('SRC-03 scheduled 7.8.2 lets iterator creation failure escape the deferred action', () => {
  const failure = new Error('open failed')
  const { clock, step } = manualClock()
  const input: Iterable<number> = {
    [Symbol.iterator]() { throw failure }
  }
  const { events, connection } = trace(scheduled(input, clock))
  assert.throws(step, error => error === failure)
  assert.deepEqual(events, [])
  assert.equal(connection.closed, false)
  connection.unsubscribe()
})

test('SRC-03 scheduled forwards iterable next failure and calls return on teardown', () => {
  const failure = new Error('pull failed')
  const { clock, step } = manualClock()
  let returns = 0
  const input = {
    [Symbol.iterator]() {
      return {
        next() { throw failure },
        return() { returns++; return { done: true, value: undefined } as const }
      }
    }
  }
  const { events } = trace(scheduled(input, clock))
  step()
  step()
  assert.deepEqual(events, [failure])
  assert.equal(returns, 1)
})

test('SRC-03 scheduled prefers async iteration to sync and can issue overlapping pulls', async () => {
  const { clock, step } = manualClock()
  const replies: ((result: IteratorResult<number>) => void)[] = []
  const input = {
    *[Symbol.iterator]() { yield 0 },
    [Symbol.asyncIterator]() {
      return {
        next: () => new Promise<IteratorResult<number>>(resolve => replies.push(resolve))
      }
    }
  }
  const { events, connection } = trace(scheduled(input, clock))
  step()
  assert.equal(replies.length, 0)
  step()
  step()
  assert.equal(replies.length, 2)
  replies[1]({ done: false, value: 2 })
  replies[0]({ done: false, value: 1 })
  await Promise.resolve()
  // Fulfillment delivers directly, without a separate notification action.
  assert.deepEqual(events, [2, 1])
  step()
  replies[2]({ done: true, value: undefined })
  await Promise.resolve()
  assert.deepEqual(events, [2, 1, complete])
  assert.equal(connection.closed, true)
})

test('SRC-03 scheduled 7.8.2 cancels future async pulls without calling iterator.return', async () => {
  const { clock, step } = manualClock()
  let pulls = 0
  let returns = 0
  const input: AsyncIterable<number> = {
    [Symbol.asyncIterator]() {
      return {
        async next() { return { done: false, value: ++pulls } },
        async return() { returns++; return { done: true, value: undefined } }
      }
    }
  }
  const { events, connection } = trace(scheduled(input, clock))
  step()
  step()
  connection.unsubscribe()
  step()
  await Promise.resolve()
  assert.equal(pulls, 1)
  assert.equal(returns, 0)
  assert.deepEqual(events, [])
})

test('SRC-03 scheduled readable fallback acquires on first pull and releases its lock on exhaustion', async () => {
  const { clock, step } = manualClock()
  const activity: string[] = []
  const input = {
    getReader() {
      activity.push('open')
      let count = 0
      return {
        async read() {
          activity.push('read')
          return count++ === 0 ? { done: false, value: 1 } as const : { done: true } as const
        },
        releaseLock() { activity.push('release') }
      }
    }
  }
  const { events } = trace(scheduled(input, clock))
  step()
  assert.deepEqual(activity, [])
  step()
  await afterMicrotasks()
  assert.deepEqual(events, [1])
  assert.deepEqual(activity, ['open', 'read'])
  step()
  await afterMicrotasks()
  assert.deepEqual(events, [1, complete])
  assert.deepEqual(activity, ['open', 'read', 'read', 'release'])
})

test('SRC-03 scheduled 7.8.2 early cancellation of a reader fallback need not release its lock', async () => {
  const { clock, step } = manualClock()
  let reads = 0
  let releases = 0
  // A reader-only test double. A native stream with an async iterator would
  // take the earlier async-iterable path instead.
  const input = {
    getReader: () => ({
      async read() { return { done: false, value: ++reads } as const },
      releaseLock() { releases++ }
    })
  }
  const { events, connection } = trace(scheduled(input, clock))
  step()
  step()
  await afterMicrotasks()
  connection.unsubscribe()
  step()
  await afterMicrotasks()
  assert.deepEqual(events, [1])
  assert.equal(reads, 1)
  assert.equal(releases, 0)
})
