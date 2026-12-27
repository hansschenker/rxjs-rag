import assert from 'node:assert/strict'
import { test } from 'node:test'
import { NEVER, Observable, defer, finalize, observeOn, of, onErrorResumeNext, take, throwError } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { complete, trace } from './source-trace.ts'

const clock = () => new TestScheduler((actual, expected) => assert.deepEqual(actual, expected))

test('SRC-05 static onErrorResumeNext completes on an empty list or a lone failure', () => {
  assert.deepEqual(trace(onErrorResumeNext()).events, [complete])
  assert.deepEqual(trace(onErrorResumeNext([])).events, [complete])
  assert.deepEqual(trace(onErrorResumeNext(throwError(() => 'last'))).events, [complete])
})

test('SRC-05 static onErrorResumeNext distinguishes a list from an array input and skips failed conversions', () => {
  const expected = [1, 2, 3, complete]
  assert.deepEqual(trace(onErrorResumeNext([of(1), [2, 3]])).events, expected)
  assert.deepEqual(trace(onErrorResumeNext(of(1), [2, 3])).events, expected)
  // A single array is the list. Each number fails conversion to an ObservableInput.
  assert.deepEqual(trace(onErrorResumeNext([1, 2])).events, [complete])
  assert.deepEqual(trace(onErrorResumeNext([[1, 2]])).events, [1, 2, complete])
  // @ts-expect-error A plain object is outside the public ObservableInput types.
  const invalid = onErrorResumeNext(of(1), {}, of(2, 3))
  assert.deepEqual(trace(invalid).events, expected)
})

test('SRC-05 static onErrorResumeNext advances on both terminals and completes on the last error', () => {
  clock().run(({ cold, hot, expectObservable, expectSubscriptions }) => {
    const first = cold('-a-|')
    const second = hot('-x--b-#')
    const last = cold('--c#')
    expectObservable(onErrorResumeNext(first, second, last)).toBe('-a--b---c|')
    expectSubscriptions(first.subscriptions).toBe('^--!')
    expectSubscriptions(second.subscriptions).toBe('---^--!')
    expectSubscriptions(last.subscriptions).toBe('------^--!')
  })
})

test('SRC-05 static onErrorResumeNext starts each consumer at its own first input', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const first = cold('-a#')
    const second = cold('-b|')
    const values = onErrorResumeNext([first, second])
    expectObservable(values).toBe('-a-b|')
    expectObservable(values, '-^').toBe('--a-b|')
    expectSubscriptions(first.subscriptions).toBe(['^-!', '-^-!'])
    expectSubscriptions(second.subscriptions).toBe(['--^-!', '---^-!'])
  })
})

test('SRC-05 static onErrorResumeNext releases each synchronous input before opening the next', () => {
  const steps: string[] = []
  const first = defer(() => {
    steps.push('open A')
    return of('a').pipe(finalize(() => steps.push('release A')))
  })
  const second = throwError(() => {
    steps.push('fail B')
    return 'failure'
  }).pipe(finalize(() => steps.push('release B')))
  const last = defer(() => { steps.push('open C'); return of('c') })
  const values = onErrorResumeNext(first, second, last)
  assert.equal(steps.length, 0)
  values.subscribe({ next: value => steps.push(value), complete: () => steps.push('done') })
  assert.deepEqual(steps, ['open A', 'a', 'release A', 'fail B', 'release B', 'open C', 'c', 'done'])
})

// In 7.8.2 subscribeNext is a finalizer. Even cancellation runs it.
test('SRC-05 static onErrorResumeNext waits on silence but cancellation can start and close later inputs in one frame', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const stalled = cold('-a------')
    const later = cold('-x|')
    const last = cold('--y#')
    expectObservable(onErrorResumeNext(stalled, later, last), '^----!').toBe('-a')
    expectSubscriptions(stalled.subscriptions).toBe('^----!')
    expectSubscriptions(later.subscriptions).toBe('-----(^!)')
    expectSubscriptions(last.subscriptions).toBe('-----(^!)')
  })
})

test('SRC-05 static onErrorResumeNext 7.8.2 take(1) stops delivery but later setup still runs with a closed subscriber', () => {
  const steps: string[] = []
  const first = of(1, 2).pipe(finalize(() => steps.push('release A')))
  const later = new Observable<number>(subscriber => {
    steps.push('closed ' + subscriber.closed)
    subscriber.next(3)
    return () => steps.push('release B')
  })
  const last = defer(() => { steps.push('factory C'); return NEVER })
  const { events } = trace(onErrorResumeNext(first, later, last).pipe(take(1)))
  assert.deepEqual(events, [1, complete])
  assert.deepEqual(steps, ['release A', 'closed true', 'release B', 'factory C'])
})

test('SRC-05 throwError calls a factory once per subscription and delivers only a synchronous error', () => {
  const created: Error[] = []
  const failures = throwError(() => {
    const failure = new Error('failed')
    created.push(failure)
    return failure
  })
  assert.equal(created.length, 0)
  for (let index = 0; index < 2; index++) {
    const errors: unknown[] = []
    const connection = failures.subscribe({
      next: () => errors.push('unexpected value'),
      complete: () => errors.push(complete),
      error: error => errors.push(error)
    })
    assert.equal(connection.closed, true)
    assert.equal(created.length, index + 1)
    assert.equal(errors.length, 1)
    assert.equal(errors[0], created[index])
  }
  assert.notEqual(created[0], created[1])
})

test('SRC-05 throwError accepts a deprecated direct value and uses a wrapper for a function-valued error', () => {
  const failure = new Error('existing')
  const direct = throwError(failure)
  assert.equal(trace(direct).events[0], failure)
  assert.equal(trace(direct).events[0], failure)
  const fn = () => 'produced'
  assert.deepEqual(trace(throwError(fn)).events, ['produced'])
  assert.equal(trace(throwError(() => fn)).events[0], fn)
})

test('SRC-05 throwError catches a factory exception during synchronous subscription', () => {
  const failure = new Error('factory')
  const errors: unknown[] = []
  const connection = throwError(() => { throw failure }).subscribe({ error: error => errors.push(error) })
  assert.equal(errors.length, 1)
  assert.equal(errors[0], failure)
  assert.equal(connection.closed, true)
})

test('SRC-05 throwError with the deprecated scheduler evaluates the factory in a zero-delay action', () => {
  const scheduler = clock()
  const steps: string[] = []
  const failures = throwError(() => {
    steps.push('factory ' + scheduler.frame)
    return 'failed'
  }, scheduler)
  scheduler.schedule(() => {
    failures.subscribe({ error: reason => steps.push(reason + ' ' + scheduler.frame) })
    steps.push('returned ' + scheduler.frame)
  }, 5)
  scheduler.flush()
  assert.deepEqual(steps, ['returned 5', 'factory 5', 'failed 5'])
})

test('SRC-05 throwError cancellation before flush prevents a scheduled factory but observeOn delays only delivery', () => {
  const scheduler = clock()
  const calls: string[] = []
  const scheduled = trace(throwError(() => calls.push('scheduled'), scheduler))
  const delayed = trace(throwError(() => calls.push('observeOn')).pipe(observeOn(scheduler)))
  scheduled.connection.unsubscribe()
  delayed.connection.unsubscribe()
  scheduler.flush()
  assert.deepEqual(calls, ['observeOn'])
  assert.deepEqual(scheduled.events, [])
  assert.deepEqual(delayed.events, [])
})

test('SRC-05 throwError 7.8.2 a factory exception inside a deferred action escapes through scheduler flush', () => {
  const scheduler = clock()
  const failure = new Error('scheduled factory')
  const { events, connection } = trace(throwError(() => { throw failure }, scheduler))
  assert.throws(() => scheduler.flush(), error => error === failure)
  assert.deepEqual(events, [])
  assert.equal(connection.closed, false)
  connection.unsubscribe()
})
