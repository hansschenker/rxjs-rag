import assert from 'node:assert/strict'
import { test } from 'node:test'
import { bindCallback, bindNodeCallback, type SchedulerLike } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { complete, trace } from './source-trace.ts'

type Success = (value: number) => void
type NodeSuccess = (error: null, value: number) => void

for (const name of ['bindCallback', 'bindNodeCallback'] as const) {
  // Adapt the same successful operation to the two callback signatures.
  const bind = (start: (done: Success) => void, clock?: SchedulerLike) =>
    name === 'bindCallback'
      ? bindCallback(start, clock)
      : bindNodeCallback((done: NodeSuccess) => start(value => done(null, value)), clock)

  test(`SRC-02 ${name} shares one lazy execution per invocation and replays its result`, () => {
    const pending: Success[] = []
    const read = bind(done => { pending.push(done) })
    const first$ = read()
    const second$ = read()
    assert.equal(pending.length, 0)

    const a = trace(first$)
    const b = trace(first$)
    assert.equal(pending.length, 1)
    const c = trace(second$)
    assert.equal(pending.length, 2)
    pending[1](20)
    assert.deepEqual(c.events, [20, complete])
    assert.deepEqual(a.events, [])
    assert.deepEqual(b.events, [])
    pending[0](10)
    assert.deepEqual(a.events, [10, complete])
    assert.deepEqual(b.events, [10, complete])
    assert.deepEqual(trace(first$).events, [10, complete])
    assert.equal(pending.length, 2)
  })

  test(`SRC-02 ${name} keeps the last synchronous success until the operation returns`, () => {
    const order: unknown[] = []
    const read = bind(done => {
      done(1)
      done(2)
      order.push('return')
    })
    const source$ = read()
    source$.subscribe({ next: value => order.push(value), complete: () => order.push(complete) })
    assert.deepEqual(order, ['return', 2, complete])
    assert.deepEqual(trace(source$).events, [2, complete])
  })

  test(`SRC-02 ${name} detaches the last observer but retains the first post-return result`, () => {
    const pending: Success[] = []
    let aborts = 0
    const read = bind(done => {
      pending.push(done)
      return () => { aborts++ }
    })
    const source$ = read()
    const cancelled = trace(source$)
    cancelled.connection.unsubscribe()
    pending[0](1)
    pending[0](2)
    assert.deepEqual(cancelled.events, [])
    assert.deepEqual(trace(source$).events, [1, complete])
    assert.equal(aborts, 0)
    assert.equal(pending.length, 1)
  })

  test(`SRC-02 ${name} schedules activation and delivery separately, including replay`, () => {
    const clock = new TestScheduler((actual, expected) => assert.deepEqual(actual, expected))
    const order: string[] = []
    const read = bind(done => {
      order.push('start')
      done(7)
      clock.schedule(() => { order.push('after producer') })
    }, clock)

    const source$ = read()
    const early = trace(source$)
    early.connection.unsubscribe()
    clock.flush()
    assert.equal(order.length, 0)
    assert.deepEqual(early.events, [])

    const pending = trace(source$)
    clock.schedule(() => {
      order.push('cancel pending delivery')
      pending.connection.unsubscribe()
    })
    clock.flush()
    assert.deepEqual(order, ['start', 'cancel pending delivery', 'after producer'])
    assert.deepEqual(pending.events, [])

    const late = trace(source$)
    assert.deepEqual(late.events, [])
    clock.flush()
    assert.deepEqual(late.events, [7, complete])
    assert.equal(order.length, 3)
  })

  test(`SRC-02 ${name} synchronous throw after success errors only the activating observer`, () => {
    const failure = new Error('operation failed before returning')
    let calls = 0
    const read = bind(done => {
      calls++
      done(7)
      throw failure
    })
    const source$ = read()
    const first = trace(source$)
    assert.deepEqual(first.events, [failure])
    assert.equal(first.connection.closed, true)
    const late = trace(source$)
    assert.deepEqual(late.events, [])
    assert.equal(late.connection.closed, false)
    late.connection.unsubscribe()
    assert.equal(calls, 1)
  })

  test(`SRC-02 ${name} selector spreads one array and runs separately for each observer`, () => {
    let starts = 0
    let selections = 0
    const failure = new Error('first selection failed')
    const select = (...values: number[]) => {
      if (++selections === 1) throw failure
      return values
    }
    const read = name === 'bindCallback'
      ? bindCallback((done: (value: number[]) => void) => { starts++; done([1, 2]) }, select)
      : bindNodeCallback((done: (error: null, value: number[]) => void) => { starts++; done(null, [1, 2]) }, select)
    const source$ = read()
    assert.deepEqual(trace(source$).events, [failure])
    assert.deepEqual(trace(source$).events, [[1, 2], complete])
    assert.equal(starts, 1)
    assert.equal(selections, 2)
  })
}

test('SRC-02 bindCallback preserves the receiver, arguments and zero, one or many result values', () => {
  const receiver = {
    offset: 3,
    read: bindCallback(function (this: { offset: number }, index: number, done: Success) {
      done(this.offset + index)
    })
  }
  assert.deepEqual(trace(receiver.read(4)).events, [7, complete])
  assert.deepEqual(trace(bindCallback((done: () => void) => done())()).events, [undefined, complete])
  const asData = new Error('ordinary payload')
  const read = bindCallback((done: (a: Error, b: number) => void) => done(asData, 4))
  assert.deepEqual(trace(read()).events, [[asData, 4], complete])
})

test('SRC-02 bindNodeCallback removes the nullish error slot before determining result shape', () => {
  const empty = bindNodeCallback((done: (error: null) => void) => done(null))
  const one = bindNodeCallback((done: (error: undefined, value: number) => void) => done(undefined, 3))
  const many = bindNodeCallback((done: (error: null, a: number, b: number) => void) => done(null, 3, 4))
  assert.deepEqual(trace(empty()).events, [undefined, complete])
  assert.deepEqual(trace(one()).events, [3, complete])
  assert.deepEqual(trace(many()).events, [[3, 4], complete])
})

test('SRC-02 bindNodeCallback immediately caches even a falsy non-nullish error over pending success', () => {
  for (const failure of [new Error('failed'), false, 0, '']) {
    const events: unknown[] = []
    let starts = 0
    const read = bindNodeCallback((done: (error: unknown, value: number) => void) => {
      starts++
      done(null, 1)
      done(failure, 2)
      events.push('return')
    })
    const source$ = read()
    source$.subscribe({
      next: value => events.push(value),
      error: error => events.push(error),
      complete: () => events.push(complete)
    })
    assert.deepEqual(events, [failure, 'return'])
    assert.deepEqual(trace(source$).events, [failure])
    assert.equal(starts, 1)
  }
})
