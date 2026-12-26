import assert from 'node:assert/strict'
import { test } from 'node:test'
import { combineLatest, concat, EMPTY, forkJoin, merge, NEVER, of, zip } from 'rxjs'
import {
  combineLatest as pipeableLatest,
  concat as pipeableConcat,
  merge as pipeableMerge,
  zip as pipeableZip
} from 'rxjs/operators'
import { TestScheduler } from 'rxjs/testing'
import { complete, trace } from './source-trace.ts'

const clock = () => new TestScheduler((actual, expected) => assert.deepEqual(actual, expected))

test('SRC-04 the same two cold inputs expose five coordination and lifetime policies', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const a = cold('-a--b---|', { a: 'A1', b: 'A2' })
    const b = cold('--x---y---|', { x: 'B1', y: 'B2' })
    const pairs = { p: ['A1', 'B1'], q: ['A2', 'B1'], r: ['A2', 'B2'] }
    const singles = { a: 'A1', b: 'A2', x: 'B1', y: 'B2' }

    expectObservable(combineLatest([a, b])).toBe('--p-q-r---|', pairs)
    expectObservable(forkJoin([a, b])).toBe('----------(r|)', pairs)
    expectObservable(zip([a, b])).toBe('--p---r-|', pairs)
    expectObservable(merge(a, b)).toBe('-ax-b-y---|', singles)
    expectObservable(concat(a, b)).toBe('-a--b-----x---y---|', singles)

    expectSubscriptions(a.subscriptions).toBe(Array(5).fill('^-------!'))
    expectSubscriptions(b.subscriptions).toBe([
      '^---------!', '^---------!', '^-------!', '^---------!', '--------^---------!'
    ])
  })
})

test('SRC-04 root functions and similarly named pipeable exports are distinct declarations', () => {
  assert.notEqual(combineLatest, pipeableLatest)
  assert.notEqual(zip, pipeableZip)
  assert.notEqual(merge, pipeableMerge)
  assert.notEqual(concat, pipeableConcat)

  const a = of('a')
  const b = of('b')
  assert.deepEqual(trace(zip([a, b])).events, [['a', 'b'], complete])
  assert.deepEqual(trace(a.pipe(pipeableZip([b]))).events, [['a', b], complete])
  assert.deepEqual(trace(merge([a, b])).events, [a, b, complete])
  assert.deepEqual(trace(concat([a, b])).events, [a, b, complete])
})

test('SRC-04 a completed empty input has different consequences from an empty input list', () => {
  for (const result$ of [combineLatest([]), forkJoin([]), zip([]), merge(), concat()]) {
    assert.deepEqual(trace(result$).events, [complete])
  }
  for (const result$ of [zip([EMPTY, NEVER]), forkJoin([EMPTY, NEVER])]) {
    assert.deepEqual(trace(result$).events, [complete])
  }
  for (const result$ of [combineLatest([EMPTY, NEVER]), merge(EMPTY, NEVER), concat(EMPTY, NEVER)]) {
    const { events, connection } = trace(result$)
    assert.equal(connection.closed, false)
    connection.unsubscribe()
    assert.deepEqual(events, [])
  }
})

test('SRC-04 cancellation releases active inputs and prevents pending sequential connections', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const a = cold('----a----|')
    const b = cold('-----b---|')
    for (const result$ of [combineLatest([a, b]), forkJoin([a, b]), zip([a, b]), merge(a, b), concat(a, b)]) {
      expectObservable<unknown>(result$, '^--!').toBe('---')
    }
    expectSubscriptions(a.subscriptions).toBe(Array(5).fill('^--!'))
    expectSubscriptions(b.subscriptions).toBe(Array(4).fill('^--!'))
  })
})

test('SRC-04 the two live sensors in the teaching guide keep their own clocks', () => {
  clock().run(({ hot, expectObservable, expectSubscriptions }) => {
    const left = hot('-A-B-|')
    const right = hot('--X---Y|')
    const pairs = { p: ['A', 'X'], q: ['B', 'X'], r: ['B', 'Y'] }

    expectObservable(combineLatest([left, right])).toBe('--pq--r|', pairs)
    expectObservable(forkJoin([left, right])).toBe('-------(r|)', pairs)
    expectObservable(zip([left, right])).toBe('--p---(r|)', pairs)
    expectObservable(merge(left, right)).toBe('-AXB--Y|')
    expectObservable(concat(left, right)).toBe('-A-B--Y|')
    expectSubscriptions(left.subscriptions).toBe(Array(5).fill('^----!'))
    expectSubscriptions(right.subscriptions).toBe([
      '^------!', '^------!', '^-----!', '^------!', '-----^-!'
    ])
  })
})
