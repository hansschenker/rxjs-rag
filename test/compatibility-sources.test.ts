import assert from 'node:assert/strict'
import { test } from 'node:test'
import {
  EMPTY, NEVER, concat, defaultIfEmpty, defer, empty, finalize, from, iif,
  never, of, pairs, queueScheduler, race, scheduled, take, takeUntil
} from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { complete, trace } from './source-trace.ts'

const clock = () => new TestScheduler((actual, expected) => assert.deepEqual(actual, expected))

test('SRC-07 pairs captures own enumerable string keys in Object.entries order', () => {
  const input = Object.assign(Object.create({ inherited: 'ignore' }), { 10: 'ten', 2: 'two', b: 'B', a: 'A', [Symbol('hidden')]: 'ignore' })
  Object.defineProperty(input, 'nonEnumerable', { value: 'ignore' })
  assert.deepEqual(trace(pairs(input)).events, [['2', 'two'], ['10', 'ten'], ['b', 'B'], ['a', 'A'], complete])
  assert.deepEqual(trace(pairs([1, , 3])).events, [['0', 1], ['2', 3], complete])
  assert.deepEqual(trace(pairs({})).events, [complete])
})

test('SRC-07 pairs reads getters and captures membership and values at call time', () => {
  let reads = 0
  const object = { get reading() { return ++reads }, label: 'old' }
  const captured = pairs(object)
  assert.equal(reads, 1)
  object.label = 'new'
  Object.assign(object, { added: true })
  assert.deepEqual(trace(captured).events, [['reading', 1], ['label', 'old'], complete])
  assert.deepEqual(trace(captured).events, [['reading', 1], ['label', 'old'], complete])
  assert.equal(reads, 1)
  const current = defer(() => from(Object.entries(object)))
  assert.deepEqual(trace(current).events, [['reading', 2], ['label', 'new'], ['added', true], complete])
})

test('SRC-07 pairs retains shallow values and reuses captured tuple references without shared execution', () => {
  const reading = { value: 1 }
  const object = { reading, label: 'original' }
  const result = pairs(object)
  reading.value = 2
  object.reading = { value: 3 }
  const a = trace(result.pipe(take(1)))
  const b = trace(result)
  assert.deepEqual(a.events, [['reading', { value: 2 }], complete])
  assert.deepEqual(b.events, [['reading', { value: 2 }], ['label', 'original'], complete])
  assert.strictEqual(a.events[0], b.events[0])
  assert.strictEqual((b.events[0] as [string, unknown])[1], reading)
})

test('SRC-07 pairs setup errors throw before an Observable is returned', () => {
  const reason = new Error('sensor getter')
  const input = { get reading(): number { throw reason } }
  assert.throws(() => pairs(input), err => err === reason)
  // Deliberately bypass the public TypeScript overloads to check JavaScript misuse.
  assert.throws(() => pairs(null as unknown as Record<string, unknown>), TypeError)
  assert.throws(() => pairs(undefined as unknown as Record<string, unknown>), TypeError)
  assert.deepEqual(trace(defer(() => pairs(input))).events, [reason])
})

test('SRC-07 pairs does not consume an iterable protocol; it reads own object entries', () => {
  let iterated = false
  const input = {
    label: 'A',
    *[Symbol.iterator]() { iterated = true; yield 8 }
  }
  assert.deepEqual(trace(pairs(input)).events, [['label', 'A'], complete])
  assert.equal(iterated, false)
  assert.deepEqual(trace(pairs(new Map([['a', 1]]))).events, [complete])
})

test('SRC-07 pairs with a scheduler defers delivery but not snapshot capture and cancels independently', () => {
  const scheduler = clock()
  const input = { a: 1, b: 2 }
  const source = pairs(input, scheduler)
  input.a = 9
  const a = trace(source)
  const b = trace(source)
  assert.deepEqual([a.events, b.events], [[], []])
  a.connection.unsubscribe()
  scheduler.flush()
  assert.deepEqual(a.events, [])
  assert.deepEqual(b.events, [['a', 1], ['b', 2], complete])
  assert.equal(b.connection.closed, true)
})

test('SRC-07 pairs scheduler variant matches scheduled Object.entries and supports early close', () => {
  const scheduler = clock()
  const input = { a: 1, b: 2 }
  scheduler.run(({ expectObservable }) => {
    const values = { a: ['a', 1], b: ['b', 2] }
    expectObservable(pairs(input, scheduler), '--^').toBe('--(ab|)', values)
    expectObservable(scheduled(Object.entries(input), scheduler), '--^').toBe('--(ab|)', values)
    expectObservable(pairs(input, scheduler).pipe(take(1))).toBe('(a|)', values)
  })
  assert.deepEqual(trace(pairs(input, queueScheduler)).events, [['a', 1], ['b', 2], complete])
})

test('SRC-07 EMPTY and NEVER are Observable values, not functions or exact function aliases', () => {
  assert.equal(typeof EMPTY, 'object')
  assert.equal(typeof NEVER, 'object')
  assert.strictEqual(empty(), EMPTY)
  assert.strictEqual(never(), NEVER)
  assert.notStrictEqual(EMPTY, NEVER)
  assert.notStrictEqual(empty(queueScheduler), EMPTY)
})

test('SRC-07 EMPTY completes synchronously and independently on every subscription', () => {
  const order: string[] = []
  for (const name of ['A', 'B']) {
    const connection = EMPTY.pipe(finalize(() => order.push(name + ' release'))).subscribe({
      next: () => assert.fail('no value'), error: assert.fail,
      complete: () => order.push(name + ' complete')
    })
    assert.equal(connection.closed, true)
    order.push(name + ' returned')
  }
  assert.deepEqual(order, ['A complete', 'A release', 'A returned', 'B complete', 'B release', 'B returned'])
})

test('SRC-07 NEVER remains open and independent until each consumer closes', () => {
  const releases: string[] = []
  const a = trace(NEVER.pipe(finalize(() => releases.push('A'))))
  const b = trace(NEVER.pipe(finalize(() => releases.push('B'))))
  assert.equal(a.connection.closed, false)
  assert.equal(b.connection.closed, false)
  a.connection.unsubscribe()
  a.connection.unsubscribe()
  assert.equal(b.connection.closed, false)
  assert.deepEqual(releases, ['A'])
  b.connection.unsubscribe()
  assert.deepEqual(releases, ['A', 'B'])
  assert.deepEqual([a.events, b.events], [[], []])
})

test('SRC-07 EMPTY releases concat at subscription time; NEVER blocks it until cancelled', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const next = cold('--x-|')
    const waiting = cold('--x-|')
    expectObservable(concat(EMPTY, next), '-^').toBe('---x-|')
    expectSubscriptions(next.subscriptions).toBe('-^---!')
    expectObservable(concat(NEVER, waiting), '-^-----!').toBe('-------')
    expectSubscriptions(waiting.subscriptions).toBe([])
  })
})

test('SRC-07 EMPTY permits fallback; NEVER only releases through external lifetime control', () => {
  const scheduler = clock()
  const released: number[] = []
  scheduler.run(({ cold, expectObservable, expectSubscriptions }) => {
    const stop = cold('---s--|')
    expectObservable(EMPTY.pipe(defaultIfEmpty('fallback'))).toBe('(f|)', { f: 'fallback' })
    expectObservable(NEVER.pipe(defaultIfEmpty('fallback')), '^----!').toBe('-----')
    expectObservable(NEVER.pipe(finalize(() => released.push(scheduler.frame)), takeUntil(stop)), '-^').toBe('----|')
    expectSubscriptions(stop.subscriptions).toBe('-^--!')
  })
  assert.deepEqual(released, [4])
})

test('SRC-07 selecting an inactive branch with iif distinguishes finished and open silence', () => {
  let active = false
  const finished = iif(() => active, of(7), EMPTY)
  const waiting = iif(() => active, of(7), NEVER)
  assert.deepEqual(trace(finished).events, [complete])
  const pending = trace(waiting)
  assert.deepEqual(pending.events, [])
  assert.equal(pending.connection.closed, false)
  active = true
  assert.deepEqual(trace(finished).events, [7, complete])
  assert.deepEqual(trace(waiting).events, [7, complete])
  assert.equal(pending.connection.closed, false)
  pending.connection.unsubscribe()
})

test('SRC-07 EMPTY terminates a race before later setup while NEVER cannot win', () => {
  let starts = 0
  const reading = defer(() => { starts++; return of(7) })
  assert.deepEqual(trace(race(EMPTY, reading)).events, [complete])
  assert.equal(starts, 0)
  assert.deepEqual(trace(race(NEVER, reading)).events, [7, complete])
  assert.equal(starts, 1)
})
