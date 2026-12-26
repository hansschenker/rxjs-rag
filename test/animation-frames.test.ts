import assert from 'node:assert/strict'
import { test, type TestContext } from 'node:test'
import { animationFrames, share, take } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { complete, trace } from './source-trace.ts'

// Keep host frame timestamps independent of performance.now() and expose request ownership.
function frameHost(t: TestContext, firstId = 1) {
  const pending = new Map<number, FrameRequestCallback>()
  const cancelled: number[] = []
  let nextId = firstId
  const host = {
    requestAnimationFrame(callback: FrameRequestCallback) {
      const id = nextId++
      pending.set(id, callback)
      return id
    },
    cancelAnimationFrame(id: number) {
      cancelled.push(id)
      pending.delete(id)
    }
  }
  for (const [key, value] of Object.entries(host)) {
    const original = Object.getOwnPropertyDescriptor(globalThis, key)
    Object.defineProperty(globalThis, key, { configurable: true, value })
    t.after(() => {
      if (original) Object.defineProperty(globalThis, key, original)
      else Reflect.deleteProperty(globalThis, key)
    })
  }
  const paint = (timestamp: number) => {
    for (const [id, callback] of [...pending]) {
      if (pending.delete(id)) callback(timestamp)
    }
  }
  return { paint, cancelled, requests: () => [...pending.keys()] }
}

test('SRC-03 animationFrames follows irregular frame arrivals and stops at unsubscription', () => {
  const clock = new TestScheduler((actual, expected) => assert.deepEqual(actual, expected))
  clock.run(({ animate, expectObservable }) => {
    animate('x--x----x---x')
    expectObservable(animationFrames(), '-^--------!').toBe('---a----b', {
      a: { timestamp: 3, elapsed: 2 },
      b: { timestamp: 8, elapsed: 7 }
    })
  })
})

test('SRC-03 animationFrames defaults to the host timestamp and measures elapsed time with performance.now', t => {
  const host = frameHost(t)
  let now = 100
  t.mock.method(performance, 'now', () => now)
  const frames$ = animationFrames()
  assert.deepEqual(host.requests(), [])
  now = 110
  const { events, connection } = trace(frames$)
  assert.deepEqual(events, [])
  assert.deepEqual(host.requests(), [1])
  now = 113
  host.paint(108) // The frame timestamp may precede the subscription.
  now = 135
  host.paint(130)
  assert.deepEqual(events, [{ timestamp: 108, elapsed: 3 }, { timestamp: 130, elapsed: 25 }])
  assert.equal(connection.closed, false)
  connection.unsubscribe()
  assert.deepEqual(host.cancelled, [3])
})

test('SRC-03 animationFrames samples a custom clock on connection and once per frame for both fields', t => {
  const host = frameHost(t)
  const readings = [100, 113, 97]
  let count = 0
  const frames$ = animationFrames({ now: () => readings[count++] })
  assert.equal(count, 0)
  const { events, connection } = trace(frames$)
  assert.equal(count, 1)
  host.paint(9)
  host.paint(18)
  assert.equal(count, 3)
  assert.deepEqual(events, [{ timestamp: 113, elapsed: 13 }, { timestamp: 97, elapsed: -3 }])
  connection.unsubscribe()
})

test('SRC-03 animationFrames reuses its default description but each subscription owns its start and loop', t => {
  const host = frameHost(t)
  let now = 10
  t.mock.method(performance, 'now', () => now)
  const frames$ = animationFrames()
  assert.equal(frames$, animationFrames())
  const left = trace(frames$)
  now = 13
  const right = trace(frames$)
  assert.deepEqual(host.requests(), [1, 2])
  now = 20
  host.paint(19)
  assert.deepEqual(host.requests(), [3, 4])
  left.connection.unsubscribe()
  assert.deepEqual(host.requests(), [4])
  now = 35
  host.paint(32)
  right.connection.unsubscribe()
  assert.deepEqual(left.events, [{ timestamp: 19, elapsed: 10 }])
  assert.deepEqual(right.events, [{ timestamp: 19, elapsed: 7 }, { timestamp: 32, elapsed: 22 }])
  assert.deepEqual(host.cancelled, [3, 5])
})

test('SRC-03 animationFrames with share uses one frame loop until the last consumer closes', t => {
  const host = frameHost(t)
  let now = 10
  const shared$ = animationFrames({ now: () => now }).pipe(share())
  const left = trace(shared$)
  now = 15
  host.paint(15)
  const right = trace(shared$)
  assert.deepEqual(right.events, [])
  assert.deepEqual(host.requests(), [2])
  left.connection.unsubscribe()
  assert.deepEqual(host.cancelled, [])
  now = 32
  host.paint(32)
  right.connection.unsubscribe()
  assert.deepEqual(left.events, [{ timestamp: 15, elapsed: 5 }])
  assert.deepEqual(right.events, [{ timestamp: 32, elapsed: 22 }])
  assert.deepEqual(host.cancelled, [3])
})

test('SRC-03 animationFrames closing before the first frame cancels the pending request once and silently', t => {
  const host = frameHost(t)
  const { events, connection } = trace(animationFrames())
  connection.unsubscribe()
  connection.unsubscribe()
  host.paint(20)
  assert.deepEqual(host.cancelled, [1])
  assert.deepEqual(host.requests(), [])
  assert.deepEqual(events, [])
})

test('SRC-03 animationFrames synchronous take(1) leaves no replacement request after delivery', t => {
  const host = frameHost(t)
  const { events, connection } = trace(animationFrames({ now: () => 3 }).pipe(take(1)))
  host.paint(20)
  assert.equal(connection.closed, true)
  assert.deepEqual(events, [{ timestamp: 3, elapsed: 0 }, complete])
  assert.deepEqual(host.requests(), [])
  assert.deepEqual(host.cancelled, [])
})

test('SRC-03 animationFrames reports an initial clock failure before requesting a frame', t => {
  const host = frameHost(t)
  const failure = new Error('clock unavailable')
  const { events, connection } = trace(animationFrames({ now: () => { throw failure } }))
  assert.deepEqual(events, [failure])
  assert.equal(connection.closed, true)
  assert.deepEqual(host.requests(), [])
})

test('SRC-03 animationFrames 7.8.2 lets a clock failure inside the host callback escape and stall the loop', t => {
  const host = frameHost(t)
  const failure = new Error('clock stopped')
  let started = false
  const { events, connection } = trace(animationFrames({ now: () => {
    if (started) throw failure
    started = true
    return 10
  } }))
  assert.throws(() => host.paint(20), failure)
  assert.deepEqual(events, [])
  assert.deepEqual(host.requests(), [])
  assert.equal(connection.closed, false)
  connection.unsubscribe()
})

test('SRC-03 animationFrames 7.8.2 skips cancellation for request ID zero but suppresses delivery and rearming', t => {
  const host = frameHost(t, 0)
  const { events, connection } = trace(animationFrames())
  connection.unsubscribe()
  assert.deepEqual(host.cancelled, [])
  assert.deepEqual(host.requests(), [0])
  host.paint(20)
  assert.deepEqual(events, [])
  assert.deepEqual(host.requests(), [])
})
