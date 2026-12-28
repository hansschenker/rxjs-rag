import assert from 'node:assert/strict'
import { test } from 'node:test'
import { TestScheduler } from 'rxjs/testing'
import { webSocket, type WebSocketSubjectConfig } from 'rxjs/webSocket'
import { complete, trace } from './source-trace.ts'

const url = 'wss://sensor.invalid'
type SocketCtor = NonNullable<WebSocketSubjectConfig<unknown>['WebSocketCtor']>

// Separate the client's close request from the server's eventual close event.
// The transport exposes only the methods and event slots that RxJS uses.
function socketFor(url: string, protocols?: string | string[]) {
  const socket = {
    url, protocols, readyState: 0, binaryType: 'blob',
    sent: [] as unknown[],
    closes: [] as [number?, string?][],
    send(value: unknown) { socket.sent.push(value) },
    close(...args: [number?, string?]) {
      socket.closes.push(args)
      socket.readyState = 2
    },
    onopen(_event: Event) {},
    onmessage(_event: { data: string }) {},
    onerror(_event: Event) {},
    onclose(_event: { wasClean: boolean }) {},
    open() {
      socket.readyState = 1
      socket.onopen(new Event('open'))
    },
    receive(data: string) { socket.onmessage({ data }) },
    finish(wasClean: boolean) {
      socket.readyState = 3
      const event = { wasClean }
      socket.onclose(event)
      return event
    }
  }
  return socket
}

function transport() {
  const sockets: ReturnType<typeof socketFor>[] = []
  function Socket(url: string, protocols?: string | string[]) {
    const socket = socketFor(url, protocols)
    sockets.push(socket)
    return socket
  }
  return { sockets, WebSocketCtor: Socket as unknown as SocketCtor }
}

test('SRC-06 webSocket queues outbound values before subscription and opening, without local echo', () => {
  const { sockets, WebSocketCtor } = transport()
  const channel = webSocket({ url, WebSocketCtor })
  channel.next({ id: 1 })
  assert.equal(sockets.length, 0)
  const { events, connection } = trace(channel)
  const socket = sockets[0]
  channel.next('ready')
  assert.deepEqual(socket.sent, [])
  socket.open()
  assert.deepEqual(socket.sent, ['{"id":1}', '"ready"'])
  channel.next(3)
  assert.deepEqual(socket.sent, ['{"id":1}', '"ready"', '3'])
  assert.deepEqual(events, [])
  socket.receive('{"id":4}')
  assert.deepEqual(events, [{ id: 4 }])
  connection.unsubscribe()
})

test('SRC-06 webSocket shares one live connection across overlapping consumers and closes on last departure', () => {
  const { sockets, WebSocketCtor } = transport()
  const feed = webSocket<string>({ url, WebSocketCtor })
  const clock = new TestScheduler((actual, expected) => assert.deepEqual(actual, expected))
  clock.run(({ expectObservable }) => {
    expectObservable(feed, '^----!').toBe('--a-b')
    expectObservable(feed, '---^---!').toBe('----b-c')
    clock.schedule(() => sockets[0].open(), 1)
    clock.schedule(() => sockets[0].receive('"a"'), 2)
    clock.schedule(() => sockets[0].receive('"b"'), 4)
    clock.schedule(() => {
      assert.deepEqual(sockets[0].closes, [])
      sockets[0].receive('"c"')
    }, 6)
  })
  assert.equal(sockets.length, 1)
  assert.deepEqual(sockets[0].closes, [[]])
})

test('SRC-06 webSocket instances at one URL use independent sockets', () => {
  const { sockets, WebSocketCtor } = transport()
  const first = trace(webSocket({ url, WebSocketCtor }))
  const second = trace(webSocket({ url, WebSocketCtor }))
  assert.equal(sockets.length, 2)
  for (const socket of sockets) socket.open()
  sockets[0].receive('1')
  sockets[1].receive('2')
  assert.deepEqual(first.events, [1])
  assert.deepEqual(second.events, [2])
  first.connection.unsubscribe()
  second.connection.unsubscribe()
})

test('SRC-06 webSocket last cancellation while connecting drops pending sends and resets the session', () => {
  const { sockets, WebSocketCtor } = transport()
  const feed = webSocket({ url, WebSocketCtor })
  const first = trace(feed)
  feed.next('discard')
  first.connection.unsubscribe()
  assert.deepEqual(sockets[0].closes, [[]])
  feed.next('new')
  const second = trace(feed)
  assert.equal(sockets.length, 2)
  sockets[1].open()
  assert.deepEqual(sockets[1].sent, ['"new"'])
  // A delayed close from the first socket must not terminate the new session.
  sockets[0].finish(false)
  sockets[1].receive('42')
  sockets[1].finish(true)
  assert.deepEqual(first.events, [])
  assert.deepEqual(second.events, [42, complete])
})

for (const wasClean of [true, false]) {
  test(`SRC-06 webSocket ${wasClean ? 'clean' : 'unclean'} close terminates all observers and allows a new subscription`, () => {
    const { sockets, WebSocketCtor } = transport()
    const feed = webSocket({ url, WebSocketCtor })
    const first = trace(feed)
    const second = trace(feed)
    sockets[0].open()
    const end = sockets[0].finish(wasClean)
    for (const { events, connection } of [first, second]) {
      assert.equal(connection.closed, true)
      assert.deepEqual(events, [wasClean ? complete : end])
    }
    assert.equal(sockets.length, 1)
    const next = trace(feed)
    assert.equal(sockets.length, 2)
    sockets[1].open()
    sockets[1].receive('5')
    assert.deepEqual(next.events, [5])
    next.connection.unsubscribe()
  })
}

test('SRC-06 webSocket complete requests a close, then the close event decides the outcome', () => {
  const { sockets, WebSocketCtor } = transport()
  const steps: string[] = []
  const feed = webSocket({
    url, WebSocketCtor,
    openObserver: { next: () => steps.push('open') },
    closingObserver: { next: () => steps.push('closing') },
    closeObserver: { next: () => steps.push('close') }
  })
  const { events, connection } = trace(feed)
  sockets[0].open()
  feed.complete()
  assert.deepEqual(steps, ['open', 'closing'])
  assert.deepEqual(sockets[0].closes, [[]])
  assert.equal(connection.closed, false)
  const end = sockets[0].finish(false)
  assert.deepEqual(steps, ['open', 'closing', 'close'])
  assert.deepEqual(events, [end])
})

test('SRC-06 webSocket outgoing error with a close code can lead to inbound completion', () => {
  const { sockets, WebSocketCtor } = transport()
  const feed = webSocket({ url, WebSocketCtor })
  const { events } = trace(feed)
  sockets[0].open()
  feed.error({ code: 4001, reason: 'finished' })
  assert.deepEqual(sockets[0].closes, [[4001, 'finished']])
  assert.deepEqual(events, [])
  sockets[0].finish(true)
  assert.deepEqual(events, [complete])
})

test('SRC-06 webSocket reports a transport error as the original event', () => {
  const { sockets, WebSocketCtor } = transport()
  const { events } = trace(webSocket({ url, WebSocketCtor }))
  const error = new Event('error')
  sockets[0].onerror(error)
  sockets[0].finish(false)
  assert.equal(events.length, 1)
  assert.equal(events[0], error)
})

test('SRC-06 webSocket constructor failure arrives on subscription', () => {
  const failure = new Error('unavailable')
  function Unavailable() { throw failure }
  const feed = webSocket({ url, WebSocketCtor: Unavailable as unknown as SocketCtor })
  assert.equal(trace(feed).events[0], failure)
})

test('SRC-06 webSocket custom codecs, protocol and binary type apply to the transport', () => {
  const { sockets, WebSocketCtor } = transport()
  const feed = webSocket<number>({
    url, WebSocketCtor, protocol: ['sensor-v1'], binaryType: 'arraybuffer',
    serializer: value => 'write ' + value,
    deserializer: event => Number(event.data.slice(5))
  })
  const { events, connection } = trace(feed)
  const socket = sockets[0]
  assert.equal(socket.url, url)
  assert.deepEqual(socket.protocols, ['sensor-v1'])
  assert.equal(socket.binaryType, 'arraybuffer')
  socket.open()
  feed.next(2)
  socket.receive('read 3')
  assert.deepEqual(socket.sent, ['write 2'])
  assert.deepEqual(events, [3])
  connection.unsubscribe()
})

test('SRC-06 webSocket uses JSON deserialization even with the deprecated resultSelector', () => {
  const { sockets, WebSocketCtor } = transport()
  const feed = webSocket({ url, WebSocketCtor, resultSelector: () => 'unused' })
  const first = trace(feed)
  const second = trace(feed)
  sockets[0].open()
  sockets[0].receive('1')
  sockets[0].receive('not JSON')
  assert.equal(first.events[0], 1)
  assert.ok(first.events[1] instanceof SyntaxError)
  assert.deepEqual(second.events, first.events)
  assert.equal(first.connection.closed && second.connection.closed, true)
  assert.deepEqual(sockets[0].closes, [[]])
})

test('SRC-06 webSocket a serializer failure without a close code becomes an invalid-close TypeError', () => {
  const { sockets, WebSocketCtor } = transport()
  const feed = webSocket({ url, WebSocketCtor, serializer: () => { throw new Error('encoding') } })
  const { events } = trace(feed)
  sockets[0].open()
  feed.next('outbound')
  assert.ok(events[0] instanceof TypeError)
  assert.match(events[0].message, /error code/)
  assert.deepEqual(sockets[0].sent, [])
  assert.deepEqual(sockets[0].closes, [[]])
})

test('SRC-06 webSocket multiplex sends one subscribe and unsubscribe per listener over one socket', () => {
  const { sockets, WebSocketCtor } = transport()
  const feed = webSocket<string>({ url, WebSocketCtor })
  const room = feed.multiplex(() => 'join', () => 'leave', message => message.startsWith('room:'))
  const first = trace(room)
  const second = trace(room)
  assert.equal(sockets.length, 1)
  const socket = sockets[0]
  socket.open()
  socket.receive('"other:1"')
  socket.receive('"room:2"')
  assert.deepEqual(first.events, ['room:2'])
  assert.deepEqual(second.events, ['room:2'])
  first.connection.unsubscribe()
  assert.deepEqual(socket.sent, ['"join"', '"join"', '"leave"'])
  assert.deepEqual(socket.closes, [])
  second.connection.unsubscribe()
  assert.deepEqual(socket.sent, ['"join"', '"join"', '"leave"', '"leave"'])
  assert.deepEqual(socket.closes, [[]])
})

test('SRC-06 webSocket resolves the host constructor on creation and instantiates it only on subscription', () => {
  const prior = Object.getOwnPropertyDescriptor(globalThis, 'WebSocket')
  const { sockets, WebSocketCtor } = transport()
  try {
    Object.defineProperty(globalThis, 'WebSocket', { configurable: true, value: WebSocketCtor })
    const feed = webSocket(url)
    assert.equal(sockets.length, 0)
    Object.defineProperty(globalThis, 'WebSocket', { configurable: true, value: undefined })
    assert.throws(() => webSocket(url), /no WebSocket constructor/)
    const subscription = feed.subscribe()
    assert.equal(sockets.length, 1)
    subscription.unsubscribe()
    assert.deepEqual(sockets[0].closes, [[]])
  } finally {
    if (prior) Object.defineProperty(globalThis, 'WebSocket', prior)
    else Reflect.deleteProperty(globalThis, 'WebSocket')
  }
})
