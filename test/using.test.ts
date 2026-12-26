import assert from 'node:assert/strict'
import { test } from 'node:test'
import { EMPTY, Observable, UnsubscriptionError, defer, finalize, of, take, using } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'

const record = (events: unknown[]) => ({
  next: (value: unknown) => events.push(value),
  error: (error: unknown) => events.push(error),
  complete: () => events.push('complete')
})

const resource = (events: unknown[]) => ({
  unsubscribe: () => events.push('release')
})

test('SRC-02 using acquires on connection and passes the resource to the source factory', () => {
  const events: unknown[] = []
  const handle = resource(events)
  const source$ = using(
    () => { events.push('acquire'); return handle },
    received => {
      events.push(received)
      return of(1, 2).pipe(finalize(() => events.push('source teardown')))
    }
  )
  assert.deepEqual(events, [])
  const connection = source$.subscribe(record(events))
  assert.equal(events[1], handle)
  assert.equal(connection.closed, true)
  connection.unsubscribe()
  assert.deepEqual(events, ['acquire', handle, 1, 2, 'complete', 'source teardown', 'release'])
})

test('SRC-02 using follows source time and releases overlapping connections independently', () => {
  const clock = new TestScheduler((actual, expected) => assert.deepEqual(actual, expected))
  const lifetimes: string[] = []
  let id = 0
  clock.run(({ cold, expectObservable, expectSubscriptions }) => {
    const failure = new Error('read failed')
    const reads$ = cold('-a-b-#', undefined, failure)
    const source$ = using(
      () => {
        const key = ++id
        lifetimes.push(`open ${key} at ${clock.frame}`)
        return { unsubscribe: () => lifetimes.push(`close ${key} at ${clock.frame}`) }
      },
      () => reads$
    )
    expectObservable(source$, '^--!').toBe('-a')
    expectObservable(source$, '--^').toBe('---a-b-#', undefined, failure)
    expectSubscriptions(reads$.subscriptions).toBe(['^--!', '--^----!'])
  })
  assert.deepEqual(lifetimes, ['open 1 at 0', 'open 2 at 2', 'close 1 at 3', 'close 2 at 7'])
})

test('SRC-02 using cancels silently, closing the source before releasing the resource once', () => {
  const events: unknown[] = []
  const pending$ = new Observable<number>(subscriber => {
    subscriber.next(1)
    return () => events.push('source teardown')
  })
  const connection = using(() => resource(events), () => pending$).subscribe(record(events))
  assert.deepEqual(events, [1])
  connection.unsubscribe()
  connection.unsubscribe()
  assert.deepEqual(events, [1, 'source teardown', 'release'])
})

test('SRC-02 using registers release even if take closes during synchronous delivery', () => {
  const events: unknown[] = []
  const source$ = using(() => resource(events), () => new Observable<number>(subscriber => {
    subscriber.next(1)
    events.push(subscriber.closed)
    return () => events.push('source teardown')
  }))
  source$.pipe(take(1)).subscribe(record(events))
  assert.deepEqual(events, [1, 'complete', true, 'source teardown', 'release'])
})

test('SRC-02 using accepts a void resource, converts array input and treats a void result as empty', () => {
  const events: unknown[] = []
  using(() => undefined, received => {
    events.push(received)
    return [1, 2]
  }).subscribe(record(events))
  using(() => resource(events), () => undefined).subscribe(record(events))
  assert.deepEqual(events, [undefined, 1, 2, 'complete', 'complete', 'release'])
})

test('SRC-02 using skips the source factory when acquisition throws', () => {
  const events: unknown[] = []
  const failure = new Error('acquisition failed')
  using(
    () => { throw failure },
    () => { events.push('source factory'); return EMPTY }
  ).subscribe(record(events))
  assert.deepEqual(events, [failure])
})

test('SRC-02 using 7.8.2 leaves an acquired resource unreleased if the source factory throws', () => {
  const events: unknown[] = []
  const failure = new Error('factory failed')
  // The release function is returned only after source.subscribe returns.
  const connection = using(
    () => { events.push('acquire'); return resource(events) },
    () => { throw failure }
  ).subscribe(record(events))
  assert.equal(connection.closed, true)
  connection.unsubscribe()
  assert.deepEqual(events, ['acquire', failure])
})

test('SRC-02 using 7.8.2 also misses release when conversion rejects a truthy invalid input', () => {
  const events: unknown[] = []
  // Deliberately cross the JavaScript boundary outside the ObservableInput type.
  using(() => resource(events), () => ({} as never)).subscribe(record(events))
  assert.equal(events.length, 1)
  assert.ok(events[0] instanceof TypeError)
})

test('SRC-02 using releases the resource when defer moves fallible setup into subscription', () => {
  const events: unknown[] = []
  const failure = new Error('setup failed')
  const result$ = using(
    () => { events.push('acquire'); return resource(events) },
    handle => defer(() => {
      assert.ok(handle)
      events.push('setup')
      throw failure
    })
  )
  result$.subscribe(record(events))
  assert.deepEqual(events, ['acquire', 'setup', failure, 'release'])
})

test('SRC-02 using releases after a producer throws inside the selected Observable', () => {
  const events: unknown[] = []
  const failure = new Error('producer failed')
  const source$ = new Observable<number>(subscriber => {
    subscriber.next(1)
    subscriber.add(() => events.push('source teardown'))
    throw failure
  })
  using(() => resource(events), () => source$).subscribe(record(events))
  assert.deepEqual(events, [1, failure, 'source teardown', 'release'])
})

test('SRC-02 using attempts both failing teardowns on cancellation and reports them to the caller', () => {
  const events: unknown[] = []
  const sourceFailure = new Error('source teardown failed')
  const releaseFailure = new Error('release failed')
  const source$ = using(
    () => ({ unsubscribe: () => { throw releaseFailure } }),
    () => new Observable<never>(() => () => { throw sourceFailure })
  )
  const connection = source$.subscribe(record(events))
  assert.throws(() => connection.unsubscribe(), (failure: unknown) => {
    assert.ok(failure instanceof UnsubscriptionError)
    assert.deepEqual(failure.errors, [sourceFailure, releaseFailure])
    return true
  })
  connection.unsubscribe()
  assert.deepEqual(events, [])
})

test('SRC-02 using 7.8.2 throws a release failure directly from subscribe after synchronous completion', () => {
  const events: unknown[] = []
  const failure = new Error('release failed')
  const source$ = using(() => ({ unsubscribe: () => { throw failure } }), () => EMPTY)
  // Adding a finalizer to the already closed connection executes it immediately.
  assert.throws(() => source$.subscribe(record(events)), error => error === failure)
  assert.deepEqual(events, ['complete'])
})
