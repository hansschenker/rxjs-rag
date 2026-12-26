import { test } from 'node:test';
import assert from 'node:assert/strict';
import { Observable, EMPTY, NEVER, of, throwError, map, filter, tap, ignoreElements, finalize, scan, reduce, mergeMap, switchMap, concatMap, exhaustMap, take, takeLast, takeUntil, takeWhile, first, EmptyError, defer, Subject, skip, skipLast, skipUntil, skipWhile, elementAt, ArgumentOutOfRangeError, distinct, distinctUntilChanged, distinctUntilKeyChanged, pairwise, sequenceEqual, find, findIndex, last, single, isEmpty, SequenceError, count, min, max, every, toArray, defaultIfEmpty, throwIfEmpty, startWith, endWith, timeout, TimeoutError, mergeAll, switchAll, concatAll, exhaustAll, combineLatestAll, combineLatestWith, withLatestFrom, zipWith, mergeWith, concatWith, from, mergeScan, switchScan, expand, groupBy, zipAll, ReplaySubject, buffer, bufferCount, bufferTime, bufferToggle, bufferWhen, window, windowCount, windowTime, windowToggle, windowWhen, ObjectUnsubscribedError, debounce, debounceTime, throttle, throttleTime, audit, timer, auditTime, sample, sampleTime, delay, delayWhen, timeInterval, timestamp, observeOn, subscribeOn, raceWith, queueScheduler, catchError, retry, repeat, onErrorResumeNextWith, retryWhen, share, shareReplay, connect, materialize, dematerialize, merge, mapTo, pluck, concatMapTo, mergeMapTo, switchMapTo, combineAll, exhaust, flatMap, repeatWhen, timeoutWith, multicast, publish, publishBehavior, publishLast, publishReplay } from 'rxjs';
import * as legacyOperators from 'rxjs/operators';
import { TestScheduler } from 'rxjs/testing';
import { retrieve$ } from '../src/reactive.ts';
import { loadKnowledge } from '../src/knowledge.mjs';

test('retrieval is lazy and each subscription obtains a fresh result', () => {
  const kb = loadKnowledge();
  const request = { query: 'scan' };
  const result$ = retrieve$(kb, request);
  const first: unknown[] = [], second: unknown[] = [];
  request.query = 'reduce';
  result$.subscribe(x => first.push(x));
  result$.subscribe(x => second.push(x));
  assert.equal(first.length, 1);
  assert.deepEqual(first, second);
  assert.notEqual(first[0], second[0]);
  assert.equal((first[0] as { query: string }).query, 'reduce');
});

test('scan and reduce emission discriminator', () => {
  new TestScheduler((a, b) => assert.deepEqual(a, b)).run(({ cold, expectObservable }) => {
    const source$ = cold('-a-b-c-|', { a: 1, b: 2, c: 3 });
    expectObservable(source$.pipe(scan((a, b) => a + b, 0))).toBe('-x-y-z-|', { x: 1, y: 3, z: 6 });
    expectObservable(source$.pipe(reduce((a, b) => a + b, 0))).toBe('-------(z|)', { z: 6 });
  });
});

test('seed and empty input', () => {
  const emitted: number[] = [];
  EMPTY.pipe(scan((a: number, b: never) => a + b, 0)).subscribe(x => emitted.push(x));
  assert.deepEqual(emitted, []);
  EMPTY.pipe(reduce((a: number, b: never) => a + b, 0)).subscribe(x => emitted.push(x));
  assert.deepEqual(emitted, [0]);
  const unseeded: number[] = [];
  EMPTY.pipe(reduce((a: never, b: never) => a + b)).subscribe(x => unseeded.push(x));
  assert.deepEqual(unseeded, []);
  of(1, 2).pipe(scan((a, b) => a + b)).subscribe(x => unseeded.push(x));
  assert.deepEqual(unseeded, [1, 3]);
});

test('four flattening policies on one time scale', () => {
  new TestScheduler((a, b) => assert.deepEqual(a, b)).run(({ cold, expectObservable }) => {
    const outer$ = cold('a-b-------|');
    const inner = (v: string) => v === 'a' ? cold('----x|') : cold('-y|');
    expectObservable(outer$.pipe(mergeMap(inner))).toBe('---yx-----|');
    expectObservable(outer$.pipe(switchMap(inner))).toBe('---y------|');
    expectObservable(outer$.pipe(concatMap(inner))).toBe('----x-y---|');
    expectObservable(outer$.pipe(exhaustMap(inner))).toBe('----x-----|');
  });
});

test('switchMap cancels previous subscription; exhaustMap never projects ignored work', () => {
  new TestScheduler((a, b) => assert.deepEqual(a, b)).run(({ cold, expectObservable, expectSubscriptions, flush }) => {
    const source$ = cold('a-b-------|');
    const innerA$ = cold('----x|');
    const innerB$ = cold('-y|');
    expectObservable(source$.pipe(switchMap(v => v === 'a' ? innerA$ : innerB$))).toBe('---y------|');
    expectSubscriptions(innerA$.subscriptions).toBe('^-!');
    expectSubscriptions(innerB$.subscriptions).toBe('--^-!');
    const projected: string[] = [];
    expectObservable(source$.pipe(exhaustMap(v => { projected.push(v); return cold('----x|'); }))).toBe('----x-----|');
    flush();
    assert.deepEqual(projected, ['a']);
  });
});

test('OP-01 map and filter preserve source timing; suppression preserves termination', () => {
  new TestScheduler((a,b) => assert.deepEqual(a,b)).run(({cold,expectObservable,expectSubscriptions}) => {
    const source$ = cold('-a-b-c-|', {a:1,b:2,c:3});
    expectObservable(source$.pipe(map(n=>n*10))).toBe('-a-b-c-|',{a:10,b:20,c:30});
    expectObservable(source$.pipe(filter(n=>n%2===1))).toBe('-a---c-|',{a:1,c:3});
    expectObservable(source$.pipe(ignoreElements())).toBe('-------|');
    expectObservable(source$.pipe(tap(()=>{}),finalize(()=>{}))).toBe('-a-b-c-|',{a:1,b:2,c:3});
    expectSubscriptions(source$.subscriptions).toBe(['^------!','^------!','^------!','^------!']);
  });
});

test('OP-01 index counts all source values and resets per connection', () => {
  const indices:number[]=[];
  const source$=of(10,20,30).pipe(filter((_,i)=>{indices.push(i);return i%2===0}),map((v,i)=>[v,i]));
  const a:unknown[]=[],b:unknown[]=[];
  source$.subscribe(v=>a.push(v));
  source$.subscribe(v=>b.push(v));
  assert.deepEqual(a,[[10,0],[30,1]]);
  assert.deepEqual(b,a);
  assert.deepEqual(indices,[0,1,2,0,1,2]);
  const inner$=of(42); let result:unknown;
  of(0).pipe(map(()=>inner$)).subscribe(v=>result=v);
  assert.equal(result,inner$);
});

test('OP-01 map/filter/tap callback throws are notification-path errors', () => {
  const err=new Error('domain failure');
  for(const op of [
    map<number,number>(()=>{throw err}),
    filter<number>(()=>{throw err}),
    tap<number>(()=>{throw err})
  ]){
    const output:unknown[]=[];let actual:unknown;
    of(1,2).pipe(op).subscribe({next:v=>output.push(v),error:e=>actual=e});
    assert.deepEqual(output,[]);
    assert.equal(actual,err);
  }
});

test('OP-01 ignoreElements still connects, forwards errors and can be cancelled', () => {
  const error=new Error('upstream');
  let visits=0;
  const values:unknown[]=[];
  of(1,2).pipe(tap(()=>visits++),ignoreElements()).subscribe(v=>values.push(v));
  assert.equal(visits,2);
  assert.deepEqual(values,[]);
  new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable,expectSubscriptions})=>{
    const fails$=cold('-a-#',{a:1},error);
    expectObservable(fails$.pipe(ignoreElements())).toBe('---#',undefined,error);
    const open$=cold('-a-b------');
    expectObservable(open$.pipe(ignoreElements()),'----!').toBe('-----');
    expectSubscriptions(open$.subscriptions).toBe('^---!');
    expectObservable(EMPTY.pipe(ignoreElements())).toBe('|');
    expectObservable(NEVER.pipe(ignoreElements()),'---!').toBe('----');
  });
});

test('OP-01 tap normal completion, failure and early teardown are distinct', () => {
  const trace:string[]=[];
  const observer={
    subscribe:()=>trace.push('subscribe'),
    next:()=>trace.push('next'),
    complete:()=>trace.push('complete'),
    error:()=>trace.push('error'),
    unsubscribe:()=>trace.push('unsubscribe'),
    finalize:()=>trace.push('finalize')
  };
  of(1).pipe(tap(observer)).subscribe({next:()=>trace.push('downstream next'),complete:()=>trace.push('downstream complete')});
  assert.deepEqual(trace,['subscribe','next','downstream next','complete','downstream complete','finalize']);
  trace.length=0;
  throwError(()=>new Error('test')).pipe(tap(observer)).subscribe({error:()=>trace.push('downstream error')});
  assert.deepEqual(trace,['subscribe','error','downstream error','finalize']);
  trace.length=0;
  NEVER.pipe(tap(observer)).subscribe().unsubscribe();
  assert.deepEqual(trace,['subscribe','unsubscribe','finalize']);
  const value={name:'same'};let output:unknown;
  of(value).pipe(tap(()=>{})).subscribe(v=>output=v);
  assert.equal(output,value);
});

test('OP-01 finalize is per subscription on complete, error and cancellation', () => {
  const trace:string[]=[];
  const completed$=of(1).pipe(finalize(()=>trace.push('finalize')));
  completed$.subscribe({next:()=>trace.push('next'),complete:()=>trace.push('complete')});
  completed$.subscribe({next:()=>trace.push('next'),complete:()=>trace.push('complete')});
  assert.deepEqual(trace,['next','complete','finalize','next','complete','finalize']);
  trace.length=0;
  throwError(()=>new Error('test')).pipe(finalize(()=>trace.push('finalize'))).subscribe({error:()=>trace.push('error')});
  assert.deepEqual(trace,['error','finalize']);
  trace.length=0;
  const sub=NEVER.pipe(finalize(()=>trace.push('finalize'))).subscribe({complete:()=>trace.push('complete')});
  sub.unsubscribe();sub.unsubscribe();
  assert.deepEqual(trace,['finalize']);
  trace.length=0;
  EMPTY.pipe(finalize(()=>trace.push('finalize'))).subscribe({complete:()=>trace.push('complete')});
  assert.deepEqual(trace,['complete','finalize']);
});

test('OP-02 prefix and suffix on the same virtual time axis',()=>{
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable,expectSubscriptions})=>{
  const s=cold('-a-b-c-d-|',{a:1,b:2,c:3,d:4});
  expectObservable(s.pipe(take(2))).toBe('-a-(b|)',{a:1,b:2});
  expectObservable(s.pipe(takeLast(2))).toBe('---------(cd|)',{c:3,d:4});
  expectSubscriptions(s.subscriptions).toBe(['^--!','^--------!']);
 });
});
test('OP-02 zero and negative count never connect; short/empty sources and per-connection state',()=>{
 let connects=0;
 const s=defer(()=>{connects++;return of(1,2,3)});
 for(const op of [take(0),take(-1),takeLast(0),takeLast(-1)]){
  const seen:unknown[]=[];s.pipe(op).subscribe({next:x=>seen.push(x),complete:()=>seen.push('complete')});
  assert.deepEqual(seen,['complete']);
 }
 assert.equal(connects,0);
 for(const op of [take(5),takeLast(5)]){
  const a:unknown[]=[],b:unknown[]=[];
  s.pipe(op).subscribe(x=>a.push(x));s.pipe(op).subscribe(x=>b.push(x));
  assert.deepEqual(a,[1,2,3]);assert.deepEqual(b,a);
  const empty:unknown[]=[];EMPTY.pipe(op).subscribe({next:x=>empty.push(x),complete:()=>empty.push('complete')});
  assert.deepEqual(empty,['complete']);
 }
});
test('OP-02 notifier next, empty completion, error and subscription ownership',()=>{
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable,expectSubscriptions})=>{
  const s=cold('-a-b-c-d-|');const stop=cold('----x|');
  expectObservable(s.pipe(takeUntil(stop))).toBe('-a-b|');
  expectSubscriptions(s.subscriptions).toBe('^---!');
  expectSubscriptions(stop.subscriptions).toBe('^---!');
  const s2=cold('-a-b-|');const empty=cold('--|');
  expectObservable(s2.pipe(takeUntil(empty))).toBe('-a-b-|');
  expectSubscriptions(s2.subscriptions).toBe('^----!');
  expectSubscriptions(empty.subscriptions).toBe('^-!');
  const s3=cold('-a-b-c-|');const err=cold('----#');
  expectObservable(s3.pipe(takeUntil(err))).toBe('-a-b#');
  expectSubscriptions(s3.subscriptions).toBe('^---!');
  expectSubscriptions(err.subscriptions).toBe('^---!');
  const s4=cold('-a-|');const late=cold('-------x|');
  expectObservable(s4.pipe(takeUntil(late))).toBe('-a-|');
  expectSubscriptions(late.subscriptions).toBe('^--!');
 });
 let connects=0;
 const s=defer(()=>{connects++;return of(1)});
 s.pipe(takeUntil(of(undefined))).subscribe();
 assert.equal(connects,0);
 s.pipe(takeUntil(EMPTY)).subscribe();
 assert.equal(connects,1);
 const error=new Error('notifier');let got:unknown;
 s.pipe(takeUntil(throwError(()=>error))).subscribe({error:e=>got=e});
 assert.equal(got,error);assert.equal(connects,1);
});
test('OP-02 takeWhile exclusive/inclusive boundary and predicate index',()=>{
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable,expectSubscriptions})=>{
  const s=cold('-a-b-c-d-|',{a:1,b:2,c:5,d:1});
  expectObservable(s.pipe(takeWhile(v=>v<5))).toBe('-a-b-|',{a:1,b:2});
  expectObservable(s.pipe(takeWhile(v=>v<5,true))).toBe('-a-b-(c|)',{a:1,b:2,c:5});
  expectSubscriptions(s.subscriptions).toBe(['^----!','^----!']);
 });
 const seen:number[]=[];const out:unknown[]=[];
 of(1,2,3).pipe(takeWhile((_,i)=>{seen.push(i);return i<1;})).subscribe(x=>out.push(x));
 assert.deepEqual(seen,[0,1]);assert.deepEqual(out,[1]);
});
test('OP-02 first match, empty error, explicit undefined default and predicate failure',()=>{
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable,expectSubscriptions})=>{
  const s=cold('-a-b-c-|',{a:1,b:2,c:3});
  expectObservable(s.pipe(first(n=>n%2===0))).toBe('---(b|)',{b:2});
  expectSubscriptions(s.subscriptions).toBe('^--!');
 });
 const errors:unknown[]=[];const values:unknown[]=[];
 EMPTY.pipe(first()).subscribe({error:e=>errors.push(e)});
 of(1,3).pipe(first(n=>n%2===0)).subscribe({error:e=>errors.push(e)});
 assert.equal(errors.length,2);assert.ok(errors.every(e=>e instanceof EmptyError));
 EMPTY.pipe(take(1)).subscribe({next:x=>values.push(x),complete:()=>values.push('complete')});
 assert.deepEqual(values,['complete']);values.length=0;
 EMPTY.pipe(first(null,undefined)).subscribe(x=>values.push(x));
 of(1,3).pipe(first(n=>n%2===0,0)).subscribe(x=>values.push(x));
 assert.deepEqual(values,[undefined,0]);
 const error=new Error('predicate');
 for(const op of [first<number>(()=>{throw error}),takeWhile<number>(()=>{throw error})]){
  let got:unknown;of(1).pipe(op).subscribe({error:e=>got=e});assert.equal(got,error);
 }
});
test('OP-02 failure, non-completion and cancellation do not flush suffix or invent a match',()=>{
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable,expectSubscriptions})=>{
  const failed=cold('-a-b-#');
  expectObservable(failed.pipe(takeLast(2))).toBe('-----#');
  expectObservable(failed.pipe(first(()=>false,0))).toBe('-----#');
  const s=cold('-a-b-c-----');
  expectObservable(s.pipe(takeLast(2)),'------!').toBe('-------');
  expectObservable(s.pipe(first(()=>false)),'------!').toBe('-------');
  expectSubscriptions(s.subscriptions).toBe(['^-----!','^-----!']);
  expectObservable(NEVER.pipe(takeLast(1)),'----!').toBe('-----');
 });
});
test('OP-02 reentrant take never forwards beyond its count',()=>{
 const s=new Subject<number>();const seen:number[]=[];let complete=0;
 s.pipe(take(1)).subscribe({next:v=>{seen.push(v);s.next(2)},complete:()=>complete++});
 s.next(1);s.next(3);assert.deepEqual(seen,[1]);assert.equal(complete,1);
});

test('OP-03 complementary prefix/suffix policies preserve distinct lifetimes',()=>{
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable,expectSubscriptions})=>{
  const s=cold('-a-b-c-d-|',{a:1,b:2,c:3,d:4});
  expectObservable(s.pipe(skip(2))).toBe('-----c-d-|',{c:3,d:4});
  expectObservable(s.pipe(skipLast(2))).toBe('-----a-b-|',{a:1,b:2});
  expectObservable(s.pipe(take(2))).toBe('-a-(b|)',{a:1,b:2});
  expectObservable(s.pipe(takeLast(2))).toBe('---------(cd|)',{c:3,d:4});
  expectSubscriptions(s.subscriptions).toBe(['^--------!','^--------!','^--!','^--------!']);
 });
});
test('OP-03 zero/negative counts, short/empty sources and state per connection',()=>{
 let connections=0;const s=defer(()=>{connections++;return of(1,2,3)});
 for(const op of [skip(0),skip(-1),skipLast(0),skipLast(-1)]){
  const out:unknown[]=[];s.pipe(op).subscribe({next:v=>out.push(v),complete:()=>out.push('complete')});
  assert.deepEqual(out,[1,2,3,'complete']);
 }
 assert.equal(connections,4);
 assert.equal(s.pipe(skipLast(0)),s);
 for(const op of [skip(3),skip(5),skipLast(3),skipLast(5)]){
  const out:unknown[]=[];s.pipe(op).subscribe({next:v=>out.push(v),complete:()=>out.push('complete')});
  assert.deepEqual(out,['complete']);
  out.length=0;EMPTY.pipe(op).subscribe({next:v=>out.push(v),complete:()=>out.push('complete')});
  assert.deepEqual(out,['complete']);
 }
 for(const [op,expected] of [[skip(1),[2,3]],[skipLast(1),[1,2]]] as const){
  const a:unknown[]=[],b:unknown[]=[];s.pipe(op).subscribe(v=>a.push(v));s.pipe(op).subscribe(v=>b.push(v));
  assert.deepEqual(a,expected);assert.deepEqual(b,expected);
 }
});
test('OP-03 count lag emits on non-completing sources; no suffix flush on error or cancel',()=>{
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable,expectSubscriptions})=>{
  const s=cold('-a-b-c-d-----');
  expectObservable(s.pipe(skipLast(2)),'----------!').toBe('-----a-b---');
  expectSubscriptions(s.subscriptions).toBe('^---------!');
  const failed=cold('-a-b-c-#');
  expectObservable(failed.pipe(skipLast(2))).toBe('-----a-#');
  expectObservable(failed.pipe(skip(5))).toBe('-------#');
  const shorter=cold('-a-b-|');
  expectObservable(shorter.pipe(skipLast(3))).toBe('-----|');
  expectObservable(NEVER.pipe(skipLast(1)),'----!').toBe('-----');
 });
});
test('OP-03 skipLast ring update precedes reentrant output',()=>{
 const s=new Subject<number>();const values:number[]=[];
 s.pipe(skipLast(1)).subscribe(v=>{values.push(v);if(v===1)s.next(3)});
 s.next(1);s.next(2);s.next(4);s.complete();
 assert.deepEqual(values,[1,2,3]);
});
test('OP-03 skipUntil opens once and releases only notifier at the boundary',()=>{
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable,expectSubscriptions})=>{
  const s=cold('-a-b-c-d-|');const gate=cold('----x-y|');
  expectObservable(s.pipe(skipUntil(gate))).toBe('-----c-d-|');
  expectSubscriptions(s.subscriptions).toBe('^--------!');
  expectSubscriptions(gate.subscriptions).toBe('^---!');
  const s2=cold('-a-b-|');const empty=cold('--|');
  expectObservable(s2.pipe(skipUntil(empty))).toBe('-----|');
  expectSubscriptions(s2.subscriptions).toBe('^----!');
  expectSubscriptions(empty.subscriptions).toBe('^-!');
  const s3=cold('-a-b-c-|');const failed=cold('----#');
  expectObservable(s3.pipe(skipUntil(failed))).toBe('----#');
  expectSubscriptions(s3.subscriptions).toBe('^---!');
  const s4=cold('-a-|');const late=cold('-------x|');
  expectObservable(s4.pipe(skipUntil(late))).toBe('---|');
  expectSubscriptions(late.subscriptions).toBe('^--!');
  const s5=cold('-a-b-c-d-');const waiting=cold('----------x');
  expectObservable(s5.pipe(skipUntil(waiting)),'------!').toBe('-------');
  expectSubscriptions(s5.subscriptions).toBe('^-----!');
  expectSubscriptions(waiting.subscriptions).toBe('^-----!');
 });
});
test('OP-03 synchronous skipUntil and independent gate per connection',()=>{
 const values:unknown[]=[];let connections=0;
 const s=defer(()=>{connections++;return of(1,2,3)});
 s.pipe(skipUntil(of(undefined))).subscribe(v=>values.push(v));assert.deepEqual(values,[1,2,3]);
 values.length=0;s.pipe(skipUntil(EMPTY)).subscribe({next:v=>values.push(v),complete:()=>values.push('complete')});
 assert.deepEqual(values,['complete']);assert.equal(connections,2);
 const error=new Error('notifier');let failure:unknown;
 s.pipe(skipUntil(throwError(()=>error))).subscribe({next:()=>assert.fail('unexpected value'),error:e=>failure=e});
 assert.equal(failure,error);
 const data=new Subject<number>(),gate=new Subject<void>();const flow=data.pipe(skipUntil(gate));
 const a:number[]=[],b:number[]=[];const sa=flow.subscribe(v=>a.push(v));data.next(1);gate.next();data.next(2);
 const sb=flow.subscribe(v=>b.push(v));data.next(3);gate.next();data.next(4);sa.unsubscribe();sb.unsubscribe();
 assert.deepEqual(a,[2,3,4]);assert.deepEqual(b,[4]);
});
test('OP-03 skipWhile includes first false value and never retests after opening',()=>{
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable,expectSubscriptions})=>{
  const s=cold('-a-b-c-d-|',{a:1,b:2,c:5,d:1});
  expectObservable(s.pipe(skipWhile(v=>v<5))).toBe('-----c-d-|',{c:5,d:1});
  expectObservable(s.pipe(takeWhile(v=>v<5))).toBe('-a-b-|',{a:1,b:2});
  expectSubscriptions(s.subscriptions).toBe(['^--------!','^----!']);
 });
 const indices:number[]=[];const values:number[]=[];
 const flow=of(1,2,5,1,2).pipe(skipWhile((v,i)=>{indices.push(i);return v<5}));
 flow.subscribe(v=>values.push(v));flow.subscribe(v=>values.push(v));
 assert.deepEqual(indices,[0,1,2,0,1,2]);assert.deepEqual(values,[5,1,2,5,1,2]);
 const error=new Error('predicate');let got:unknown;
 of(1).pipe(skipWhile(()=>{throw error})).subscribe({error:e=>got=e});assert.equal(got,error);
});
test('OP-03 elementAt index, absence/default, construction error and early teardown',()=>{
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable,expectSubscriptions})=>{
  const s=cold('-a-b-c-d-|');expectObservable(s.pipe(elementAt(2))).toBe('-----(c|)');
  expectSubscriptions(s.subscriptions).toBe('^----!');
  const nonending=cold('-a-b------');expectObservable(nonending.pipe(elementAt(5)),'------!').toBe('-------');
  expectSubscriptions(nonending.subscriptions).toBe('^-----!');
 });
 assert.throws(()=>elementAt(-1),ArgumentOutOfRangeError);
 assert.throws(()=>elementAt(-1,0),ArgumentOutOfRangeError);
 const errors:unknown[]=[],values:unknown[]=[];
 EMPTY.pipe(elementAt(0)).subscribe({error:e=>errors.push(e)});
 of(1,2).pipe(elementAt(2)).subscribe({error:e=>errors.push(e)});
 assert.equal(errors.length,2);assert.ok(errors.every(e=>e instanceof ArgumentOutOfRangeError));
 EMPTY.pipe(elementAt(0,undefined)).subscribe(v=>values.push(v));
 of(1,2).pipe(elementAt(4,0)).subscribe(v=>values.push(v));
 of(1,2).pipe(elementAt(0)).subscribe(v=>values.push(v));assert.deepEqual(values,[undefined,0,1]);
 const failure=new Error('source');let got:unknown;
 throwError(()=>failure).pipe(elementAt(2,0)).subscribe({error:e=>got=e,next:()=>assert.fail('unexpected default')});
 assert.equal(got,failure);
 const flow=of(1,2,3).pipe(elementAt(1));const a:number[]=[],b:number[]=[];
 flow.subscribe(v=>a.push(v));flow.subscribe(v=>b.push(v));assert.deepEqual(a,[2]);assert.deepEqual(b,[2]);
});

test('OP-04 distinct versus last-emitted change detection and adjacency',()=>{
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable,expectSubscriptions})=>{
  const s=cold('-a-a-b-a-b-c-|',{a:1,b:2,c:3});
  expectObservable(s.pipe(distinct())).toBe('-a---b-----c-|',{a:1,b:2,c:3});
  expectObservable(s.pipe(distinctUntilChanged())).toBe('-a---b-a-b-c-|',{a:1,b:2,c:3});
  expectObservable(s.pipe(pairwise())).toBe('---p-q-r-q-s-|',{p:[1,1],q:[1,2],r:[2,1],s:[2,3]});
  expectSubscriptions(s.subscriptions).toBe(['^------------!','^------------!','^------------!']);
 });
});
test('OP-04 Set equality versus strict equality, references and independent history',()=>{
 const values:unknown[]=[NaN,NaN,0,-0,1,1,0];
 const collect=(op:any)=>{const out:unknown[]=[];of(...values).pipe(op).subscribe(v=>out.push(v));return out;};
 assert.deepEqual(collect(distinct()),[NaN,0,1]);
 assert.deepEqual(collect(distinctUntilChanged()),[NaN,NaN,0,1,0]);
 const a={id:1},b={id:1},c={id:2};
 const refs:unknown[]=[],keys:unknown[]=[];
 of(a,b,a,c).pipe(distinct()).subscribe(v=>refs.push(v));
 of(a,b,a,c).pipe(distinct(x=>x.id)).subscribe(v=>keys.push(v));
 assert.deepEqual(refs,[a,b,c]);assert.equal(refs[1],b);assert.deepEqual(keys,[a,c]);assert.equal(keys[0],a);
 const flow=of(1,1,2,1).pipe(distinct());const x:number[]=[],y:number[]=[];
 flow.subscribe(v=>x.push(v));flow.subscribe(v=>y.push(v));assert.deepEqual(x,[1,2]);assert.deepEqual(y,x);
});
test('OP-04 distinct flush next resets history; completion is not reset; ownership',()=>{
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable,expectSubscriptions})=>{
  const s=cold('-a-a-b-a-b-a-|');const flush=cold('------x--|');
  expectObservable(s.pipe(distinct(undefined,flush))).toBe('-a---b-a-b---|');
  expectSubscriptions(s.subscriptions).toBe('^------------!');
  expectSubscriptions(flush.subscriptions).toBe('^--------!');
  const s2=cold('-a-a-|');const empty=cold('--|');
  expectObservable(s2.pipe(distinct(undefined,empty))).toBe('-a---|');
  const s3=cold('-a-a-b-|');const failure=cold('----#');
  expectObservable(s3.pipe(distinct(undefined,failure))).toBe('-a--#');
  expectSubscriptions(s3.subscriptions).toBe('^---!');
  expectSubscriptions(failure.subscriptions).toBe('^---!');
  const s4=cold('-a-a-b-c-');const late=cold('----------x');
  expectObservable(s4.pipe(distinct(undefined,late)),'------!').toBe('-a---b-');
  expectSubscriptions(s4.subscriptions).toBe('^-----!');
  expectSubscriptions(late.subscriptions).toBe('^-----!');
 });
});
test('OP-04 comparator observes last emitted key; selector always runs',()=>{
 const compared:number[][]=[],selected:number[]=[],out:number[]=[];
 of(1,2,3,4,5).pipe(distinctUntilChanged((a,b)=>{compared.push([a,b]);return Math.abs(a-b)<2;},v=>{selected.push(v);return v;})).subscribe(v=>out.push(v));
 assert.deepEqual(out,[1,3,5]);assert.deepEqual(compared,[[1,2],[1,3],[3,4],[3,5]]);assert.deepEqual(selected,[1,2,3,4,5]);
 const flow=of(1,1,2).pipe(distinctUntilChanged());const a:number[]=[],b:number[]=[];
 flow.subscribe(v=>a.push(v));flow.subscribe(v=>b.push(v));assert.deepEqual(a,[1,2]);assert.deepEqual(b,a);
});
test('OP-04 property comparison rereads last object rather than snapshot key',()=>{
 const a={key:1},b={key:2},c={key:2},d={key:3};
 const out:unknown[]=[];of(a,b,c,d).pipe(distinctUntilKeyChanged('key')).subscribe(v=>out.push(v));
 assert.deepEqual(out,[a,b,d]);assert.equal(out[1],b);
 const s=new Subject<{key:number}>();const property:unknown[]=[],snapshot:unknown[]=[];
 s.pipe(distinctUntilKeyChanged('key')).subscribe(v=>property.push(v));
 s.pipe(distinctUntilChanged(undefined,v=>v.key)).subscribe(v=>snapshot.push(v));
 const obj={key:1};s.next(obj);obj.key=2;const next={key:2};s.next(next);
 assert.equal(property.length,1);assert.equal(snapshot.length,2);assert.equal(snapshot[1],next);
 const compared:number[][]=[];of({key:1},{key:2},{key:4}).pipe(distinctUntilKeyChanged('key',(a,b)=>{compared.push([a,b]);return Math.abs(a-b)<2})).subscribe();
 assert.deepEqual(compared,[[1,2],[1,4]]);
});
test('OP-04 memory updated before downstream reentrant next',()=>{
 for(const op of [distinct<number>(),distinctUntilChanged<number>()]){
  const s=new Subject<number>();const out:number[]=[];
  s.pipe(op).subscribe(v=>{out.push(v);if(out.length===1)s.next(v)});
  s.next(1);s.next(2);assert.deepEqual(out,[1,2]);
 }
 const s=new Subject<number>();const out:number[][]=[];
 s.pipe(pairwise()).subscribe(pair=>{out.push(pair);if(out.length===1)s.next(3)});
 s.next(1);s.next(2);s.next(4);assert.deepEqual(out,[[1,2],[2,3],[3,4]]);
});
test('OP-04 empty, single and failure/cancellation behavior; callback failures',()=>{
 const s=of(1);const result:unknown[]=[];
 EMPTY.pipe(pairwise()).subscribe({next:v=>result.push(v),complete:()=>result.push('complete')});
 s.pipe(pairwise()).subscribe({next:v=>result.push(v),complete:()=>result.push('complete')});
 assert.deepEqual(result,['complete','complete']);
 for(const op of [distinct<number>(),distinctUntilChanged<number>(),pairwise<number>()]){
  const failure=new Error('source');let got:unknown;
  throwError(()=>failure).pipe(op).subscribe({error:e=>got=e});assert.equal(got,failure);
 }
 const failure=new Error('callback');
 for(const op of [distinct<number,number>(()=>{throw failure}),distinctUntilChanged<number>(()=>{throw failure}),distinctUntilChanged<number,number>(undefined as any,()=>{throw failure})]){
  let got:unknown;of(1,2).pipe(op).subscribe({error:e=>got=e});assert.equal(got,failure);
 }
 let got:unknown;of({k:1},{k:2}).pipe(distinctUntilKeyChanged('k',()=>{throw failure})).subscribe({error:e=>got=e});assert.equal(got,failure);
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable,expectSubscriptions})=>{
  const s=cold('-a-b-c-');expectObservable(s.pipe(pairwise()),'----!').toBe('---x-',{x:['a','b']});expectSubscriptions(s.subscriptions).toBe('^---!');
 });
});
test('OP-04 sequenceEqual true requires both completion; false on mismatch; subscription teardown',()=>{
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable,expectSubscriptions})=>{
  const a=cold('-a-b---|');const b=cold('---a-b---|');
  expectObservable(a.pipe(sequenceEqual(b))).toBe('---------(t|)',{t:true});
  expectSubscriptions(a.subscriptions).toBe('^------!');expectSubscriptions(b.subscriptions).toBe('^--------!');
  const c=cold('-a-b-c-d-|');const d=cold('---a-x-y-z-|');
  expectObservable(c.pipe(sequenceEqual(d))).toBe('-----(f|)',{f:false});
  expectSubscriptions(c.subscriptions).toBe('^----!');expectSubscriptions(d.subscriptions).toBe('^----!');
  const e=cold('-a-|');const g=cold('-a---b-|');
  expectObservable(e.pipe(sequenceEqual(g))).toBe('-----(f|)',{f:false});
  expectSubscriptions(e.subscriptions).toBe('^--!');expectSubscriptions(g.subscriptions).toBe('^----!');
 });
});
test('OP-04 sequenceEqual length characterization (known 7.8.2 false positive), pending and cancellation',()=>{
 const outcomes:unknown[]=[];
 EMPTY.pipe(sequenceEqual(EMPTY)).subscribe(v=>outcomes.push(v));
 of(1,2).pipe(sequenceEqual(of(2,1))).subscribe(v=>outcomes.push(v));
 of(1,2).pipe(sequenceEqual(of(1))).subscribe(v=>outcomes.push(v));
 of(1).pipe(sequenceEqual(of(1,2))).subscribe(v=>outcomes.push(v));
 assert.deepEqual(outcomes,[true,false,false,false]);
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable,expectSubscriptions})=>{
  const a=cold('-a-b-c----|');const b=cold('-----a-|');
  // Intended contract: false (different lengths). Actual 7.8.2: true, because only
  // the earlier-completing peer's queue is checked. Characterization, not conformance.
  expectObservable(a.pipe(sequenceEqual(b))).toBe('----------(t|)',{t:true});
  const longerFirst=cold('-a-b-c-|');const shorterLast=cold('-----a----|');
  expectObservable(longerFirst.pipe(sequenceEqual(shorterLast))).toBe('----------(f|)',{f:false});
  // The defect also occurs when compareTo, not source, is the longer last-completing input.
  const shortSource=cold('-----a-|');const longPeer=cold('-a-b-c----|');
  expectObservable(shortSource.pipe(sequenceEqual(longPeer))).toBe('----------(t|)',{t:true});
  expectSubscriptions(a.subscriptions).toBe('^---------!');expectSubscriptions(b.subscriptions).toBe('^------!');
  const c=cold('-a-b-c-----');const d=cold('-----a-|');
  expectObservable(c.pipe(sequenceEqual(d)),'----------!').toBe('-----------');
  expectSubscriptions(c.subscriptions).toBe('^---------!');expectSubscriptions(d.subscriptions).toBe('^------!');
  expectObservable(EMPTY.pipe(sequenceEqual(NEVER)),'----!').toBe('-----');
  expectObservable(NEVER.pipe(sequenceEqual(EMPTY)),'----!').toBe('-----');
 });
});
test('OP-04 sequenceEqual comparator argument order depends on arriving side; errors propagate',()=>{
 const args:number[][]=[],values:boolean[]=[];
 of(1).pipe(sequenceEqual(of(2),(a,b)=>{args.push([a,b]);return a>b})).subscribe(v=>values.push(v));
 const a=new Subject<number>(),b=new Subject<number>();
 a.pipe(sequenceEqual(b,(x,y)=>{args.push([x,y]);return x>y})).subscribe(v=>values.push(v));
 b.next(2);a.next(1);a.complete();b.complete();
 assert.deepEqual(args,[[2,1],[1,2]]);assert.deepEqual(values,[true,false]);
 const failure=new Error('comparison');const errors:unknown[]=[];
 of(1).pipe(sequenceEqual(of(1),()=>{throw failure})).subscribe({error:e=>errors.push(e)});
 NEVER.pipe(sequenceEqual(throwError(()=>failure))).subscribe({error:e=>errors.push(e)});
 throwError(()=>failure).pipe(sequenceEqual(NEVER)).subscribe({error:e=>errors.push(e)});
 assert.deepEqual(errors,[failure,failure,failure]);
});

test('OP-05 first match vs final selection vs uniqueness vs emptiness',()=>{
 // Error stack traces describe allocation sites, not the notification contract.
 // Retain frame, kind, name, message and actual error class in the comparison.
 const normalize=(messages:any[])=>messages.map(m=>m.notification?.kind==='E'
   ? {...m,notification:{...m.notification,error:{name:m.notification.error.name,message:m.notification.error.message,isSequenceError:m.notification.error instanceof SequenceError}}}
   : m);
 new TestScheduler((a,b)=>assert.deepEqual(normalize(a),normalize(b))).run(({cold,expectObservable,expectSubscriptions})=>{
  const source=()=>cold('-a-b-c-d-|',{a:1,b:2,c:3,d:4});
  const even=(v:number)=>v%2===0;
  const a=source(),b=source(),c=source(),d=source(),e=source();
  expectObservable(a.pipe(find(even))).toBe('---(b|)',{b:2});
  expectObservable(b.pipe(findIndex(even))).toBe('---(i|)',{i:1});
  expectObservable(c.pipe(last(even))).toBe('---------(d|)',{d:4});
  expectObservable(d.pipe(single(even))).toBe('-------#',undefined,new SequenceError('Too many matching values'));
  expectObservable(e.pipe(isEmpty())).toBe('-(f|)',{f:false});
  expectSubscriptions(a.subscriptions).toBe('^--!');expectSubscriptions(b.subscriptions).toBe('^--!');
  expectSubscriptions(c.subscriptions).toBe('^--------!');expectSubscriptions(d.subscriptions).toBe('^------!');expectSubscriptions(e.subscriptions).toBe('^!');
 });
});
test('OP-05 empty and no-match outcomes distinguish values and errors',()=>{
 const read=(source:any)=>{const values:unknown[]=[],errors:string[]=[];let completed=false;source.subscribe({next:(v:unknown)=>values.push(v),error:(e:Error)=>errors.push(e.name),complete:()=>completed=true});return {values,errors,completed}};
 const ok=(v:unknown)=>({values:[v],errors:[],completed:true});
 const fail=(name:string)=>({values:[],errors:[name],completed:false});
 for(const source of [EMPTY,of(1,3)]){
  assert.deepEqual(read(source.pipe(find(()=>false))),ok(undefined));
  assert.deepEqual(read(source.pipe(findIndex(()=>false))),ok(-1));
  assert.deepEqual(read(source.pipe(last(()=>false))),fail('EmptyError'));
  assert.deepEqual(read(source.pipe(last(()=>false,'fallback'))),ok('fallback'));
 }
 assert.deepEqual(read(EMPTY.pipe(last(null,undefined))),ok(undefined));
 assert.deepEqual(read(EMPTY.pipe(single())),fail('EmptyError'));
 assert.deepEqual(read(of(1,3).pipe(single(()=>false))),fail('NotFoundError'));
 assert.deepEqual(read(of(1,1).pipe(single())),fail('SequenceError'));
 assert.deepEqual(read(of(1,2,3).pipe(single(v=>v===2))),ok(2));
 assert.deepEqual(read(of(undefined).pipe(single())),ok(undefined));
 assert.deepEqual(read(EMPTY.pipe(isEmpty())),ok(true));
 for(const v of [undefined,null,false,0,[]])assert.deepEqual(read(of(v).pipe(isEmpty())),ok(false));
 assert.deepEqual(read(of(undefined).pipe(find(()=>true))),ok(undefined));
});
test('OP-05 predicate receives source positions and state is per connection',()=>{
 const source=of(9,8,7),seen:number[]=[],values:number[]=[];
 const out=source.pipe(findIndex((v,i,s)=>{assert.equal(s,source);seen.push(i);return v===8}));
 out.subscribe(v=>values.push(v));out.subscribe(v=>values.push(v));
 assert.deepEqual(seen,[0,1,0,1]);assert.deepEqual(values,[1,1]);
 const indices:number[]=[];source.pipe(last((v,i,s)=>{assert.equal(s,source);indices.push(i);return true})).subscribe();
 assert.deepEqual(indices,[0,1,2]);
});
test('OP-05 unique success waits for completion and ignores nonmatches',()=>{
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable,expectSubscriptions})=>{
  const source=cold('-a-b-c-|',{a:1,b:2,c:3});
  expectObservable(source.pipe(single(v=>v===2))).toBe('-------(b|)',{b:2});
  expectSubscriptions(source.subscriptions).toBe('^------!');
 });
});
test('OP-05 absence is not inferred from silence or unsubscription',()=>{
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable,expectSubscriptions})=>{
  const a=cold<number>('----------'),b=cold('-a--------',{a:1}),c=cold('-a--------',{a:1});
  expectObservable(a.pipe(isEmpty()),'-----!').toBe('------');
  expectObservable(b.pipe(last()),'-----!').toBe('------');
  expectObservable(c.pipe(single()),'-----!').toBe('------');
  expectSubscriptions(a.subscriptions).toBe('^----!');expectSubscriptions(b.subscriptions).toBe('^----!');expectSubscriptions(c.subscriptions).toBe('^----!');
  expectObservable(NEVER.pipe(find(()=>true)),'-----!').toBe('------');
  expectObservable(NEVER.pipe(findIndex(()=>true)),'-----!').toBe('------');
 });
});
test('OP-05 source and predicate failures never become absence or success',()=>{
 const failure=new Error('source failed'),predicateError=new Error('predicate failed');
 const operators=[find(()=>false),findIndex(()=>false),last(null,'fallback'),single(),isEmpty()];
 for(const op of operators){const values:unknown[]=[],errors:unknown[]=[];throwError(()=>failure).pipe(op).subscribe({next:v=>values.push(v),error:e=>errors.push(e)});assert.deepEqual(values,[]);assert.deepEqual(errors,[failure]);}
 for(const op of [find,findIndex,last,single]){const errors:unknown[]=[];of(1).pipe(op(()=>{throw predicateError})).subscribe({error:e=>errors.push(e)});assert.deepEqual(errors,[predicateError]);}
 const s=new Subject<number>(),seen:unknown[]=[];s.pipe(last()).subscribe({next:v=>seen.push(v),error:e=>seen.push(e)});s.next(1);s.error(failure);assert.deepEqual(seen,[failure]);
});
test('OP-05 early decision stops synchronous predicate work',()=>{
 let calls=0;const values:unknown[]=[];
 of(1,2,3,4).pipe(find(v=>{calls++;return v===2})).subscribe(v=>values.push(v));
 assert.equal(calls,2);assert.deepEqual(values,[2]);
 calls=0;let error:unknown;of(1,2,3,4).pipe(single(v=>{calls++;return v%2===0||v===1})).subscribe({error:e=>error=e});
 assert.equal(calls,2);assert.ok(error instanceof SequenceError);
});

test('OP-06 terminal aggregates and early counterexample on one time scale',()=>{
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable,expectSubscriptions})=>{
  const source=()=>cold('-a-b-c-|',{a:3,b:1,c:2});
  const a=source(),b=source(),c=source(),d=source(),e=source(),f=source();
  expectObservable(a.pipe(count())).toBe('-------(n|)',{n:3});
  expectObservable(b.pipe(count(v=>v>1))).toBe('-------(n|)',{n:2});
  expectObservable(c.pipe(min())).toBe('-------(b|)',{b:1});
  expectObservable(d.pipe(max())).toBe('-------(a|)',{a:3});
  expectObservable(e.pipe(every(v=>v>1))).toBe('---(f|)',{f:false});
  expectObservable(f.pipe(toArray())).toBe('-------(r|)',{r:[3,1,2]});
  for(const s of [a,b,c,d,f])expectSubscriptions(s.subscriptions).toBe('^------!');
  expectSubscriptions(e.subscriptions).toBe('^--!');
 });
});
test('OP-06 empty outcomes and singleton presence are not interchangeable',()=>{
 const read=(source:any)=>{const values:unknown[]=[];let completed=false;source.subscribe({next:(v:unknown)=>values.push(v),complete:()=>completed=true});return {values,completed}};
 const done=(...values:unknown[])=>({values,completed:true});
 assert.deepEqual(read(EMPTY.pipe(count())),done(0));
 assert.deepEqual(read(of(1,2).pipe(count(()=>false))),done(0));
 assert.deepEqual(read(EMPTY.pipe(min())),done());
 assert.deepEqual(read(EMPTY.pipe(max())),done());
 assert.deepEqual(read(EMPTY.pipe(every(Boolean))),done(true));
 assert.deepEqual(read(EMPTY.pipe(toArray())),done([]));
 assert.deepEqual(read(of(undefined).pipe(min())),done(undefined));
 assert.deepEqual(read(of(undefined).pipe(max())),done(undefined));
 assert.deepEqual(read(of(undefined).pipe(toArray())),done([undefined]));
});
test('OP-06 count indexes all arrivals and starts from zero per connection',()=>{
 const calls:number[][]=[],values:number[]=[];
 const out=of(2,3,4,5).pipe(count((v,i)=>{calls.push([v,i]);return v%2===0}));
 out.subscribe(v=>values.push(v));out.subscribe(v=>values.push(v));
 assert.deepEqual(values,[2,2]);
 assert.deepEqual(calls,[[2,0],[3,1],[4,2],[5,3],[2,0],[3,1],[4,2],[5,3]]);
});
test('OP-06 extrema choose later tied references and compare candidate before incoming',()=>{
 const a={key:2,id:'a'},b={key:1,id:'b'},c={key:1,id:'c'},d={key:2,id:'d'};
 const calls:string[][]=[],lo:typeof a[]=[],hi:typeof a[]=[];
 of(a,b,c,d).pipe(min((x,y)=>{calls.push([x.id,y.id]);return x.key-y.key})).subscribe(v=>lo.push(v));
 assert.deepEqual(calls,[['a','b'],['b','c'],['c','d']]);assert.equal(lo[0],c);
 calls.length=0;
 of(a,b,c,d).pipe(max((x,y)=>{calls.push([x.id,y.id]);return x.key-y.key})).subscribe(v=>hi.push(v));
 assert.deepEqual(calls,[['a','b'],['a','c'],['a','d']]);assert.equal(hi[0],d);
 let comparisons=0;
 of(a).pipe(min(()=>{comparisons++;return 0})).subscribe(v=>assert.equal(v,a));
 of(a).pipe(max(()=>{comparisons++;return 0})).subscribe(v=>assert.equal(v,a));
 assert.equal(comparisons,0);
});
test('OP-06 extrema are relational folds, not Math.min or Math.max with NaN',()=>{
 const values:unknown[]=[];
 of(1,NaN,2).pipe(min()).subscribe(v=>values.push(v));
 of(1,NaN,2).pipe(max()).subscribe(v=>values.push(v));
 of(2,NaN).pipe(min()).subscribe(v=>values.push(v));
 of(2,NaN).pipe(max()).subscribe(v=>values.push(v));
 of(1,3,2).pipe(min((x,y)=>y-x)).subscribe(v=>values.push(v));
 of(1,3,2).pipe(max((x,y)=>y-x)).subscribe(v=>values.push(v));
 assert.deepEqual(values,[2,2,NaN,NaN,3,1]);
});
test('OP-06 every tests indices and context, short-circuits, and waits for true',()=>{
 const source=of(2,4,3,6),ctx={divisor:2},calls:number[]=[],values:boolean[]=[];
 source.pipe(every(function(this:typeof ctx,v,i,s){assert.equal(this,ctx);assert.equal(s,source);calls.push(i);return v%this.divisor===0},ctx)).subscribe(v=>values.push(v));
 assert.deepEqual(calls,[0,1,2]);assert.deepEqual(values,[false]);
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable,expectSubscriptions})=>{
  const all=cold('-a-b-|',{a:2,b:4});
  expectObservable(all.pipe(every(v=>v%2===0))).toBe('-----(t|)',{t:true});
  expectSubscriptions(all.subscriptions).toBe('^----!');
 });
});
test('OP-06 toArray allocates a fresh container for each connection and preserves references',()=>{
 const a={id:1},b={id:2};const output=of(a,b,a).pipe(toArray());const arrays:typeof a[][]=[];
 output.subscribe(v=>arrays.push(v));output.subscribe(v=>arrays.push(v));
 assert.deepEqual(arrays,[[a,b,a],[a,b,a]]);assert.notEqual(arrays[0],arrays[1]);
 assert.equal(arrays[0][0],a);assert.equal(arrays[0][2],a);
 arrays[0].pop();assert.equal(arrays[1].length,3);
 const emptyArrays:unknown[][]=[];const empty=EMPTY.pipe(toArray());
 empty.subscribe(v=>emptyArrays.push(v));empty.subscribe(v=>emptyArrays.push(v));
 assert.deepEqual(emptyArrays,[[],[]]);assert.notEqual(emptyArrays[0],emptyArrays[1]);
});
test('OP-06 no terminal result on a pending or cancelled connection',()=>{
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable,expectSubscriptions})=>{
  const ops=[count(),min(),max(),every(()=>true),toArray()];
  for(const op of ops){
   const s=cold('-a-b--------',{a:1,b:2});
   expectObservable(s.pipe(op),'-----!').toBe('------');
   expectSubscriptions(s.subscriptions).toBe('^----!');
   expectObservable(NEVER.pipe(op),'-----!').toBe('------');
  }
 });
});
test('OP-06 source and user-function failures propagate without partial results',()=>{
 const failure=new Error('source'),userError=new Error('user function');
 for(const op of [count(),min(),max(),every(()=>true),toArray()]){
  const subject=new Subject<number>(),values:unknown[]=[],errors:unknown[]=[];
  subject.pipe(op).subscribe({next:v=>values.push(v),error:e=>errors.push(e)});
  subject.next(1);subject.error(failure);assert.deepEqual(values,[]);assert.deepEqual(errors,[failure]);
 }
 for(const op of [count(()=>{throw userError}),min(()=>{throw userError}),max(()=>{throw userError}),every(()=>{throw userError})]){
  const values:unknown[]=[],errors:unknown[]=[];
  of(1,2).pipe(op).subscribe({next:v=>values.push(v),error:e=>errors.push(e)});
  assert.deepEqual(values,[]);assert.deepEqual(errors,[userError]);
 }
});
test('OP-06 generic fold seed and release differ from specialized terminal policies',()=>{
 const source=of(3,1,2),running:number[]=[],final:number[]=[],seeded:number[]=[],unseeded:number[]=[];
 source.pipe(scan((a,b)=>a+b,0)).subscribe(v=>running.push(v));
 source.pipe(reduce((a,b)=>a+b,0)).subscribe(v=>final.push(v));
 EMPTY.pipe(reduce((a:number,b:never)=>a+b,0)).subscribe(v=>seeded.push(v));
 EMPTY.pipe(reduce((a:never,b:never)=>a+b)).subscribe(v=>unseeded.push(v));
 assert.deepEqual(running,[3,4,6]);assert.deepEqual(final,[6]);assert.deepEqual(seeded,[0]);assert.deepEqual(unseeded,[]);
});

test('RCM local normal completion establishes scoped finality; error and cancellation do not',()=>{
 const observed=()=>{const values:unknown[]=[],errors:unknown[]=[];let completed=false;return {values,errors,get completed(){return completed},observer:{next:(v:unknown)=>values.push(v),error:(e:unknown)=>errors.push(e),complete:()=>completed=true}}};
 const source=new Subject<number>(),result=observed();
 source.pipe(reduce((a,b)=>a+b,0)).subscribe(result.observer);
 source.next(2);source.next(3);assert.deepEqual(result.values,[]);source.complete();
 assert.deepEqual(result.values,[5]);assert.equal(result.completed,true);
 const cancel=new Subject<number>(),r=observed();const sub=cancel.pipe(reduce((a,b)=>a+b,0)).subscribe(r.observer);
 cancel.next(2);sub.unsubscribe();cancel.complete();assert.deepEqual(r.values,[]);assert.equal(r.completed,false);
 const broken=new Subject<number>(),bad=observed(),failure=new Error('failed');
 broken.pipe(reduce((a,b)=>a+b,0)).subscribe(bad.observer);
 broken.next(2);broken.error(failure);assert.deepEqual(bad.values,[]);assert.deepEqual(bad.errors,[failure]);assert.equal(bad.completed,false);
 // Local take boundary establishes finality of the observed prefix, not the producer.
 const live=new Subject<number>(),prefix=observed(),outside:number[]=[];
 live.subscribe(v=>outside.push(v));live.pipe(take(2),reduce((a,b)=>a+b,0)).subscribe(prefix.observer);
 live.next(2);live.next(3);live.next(99);
 assert.deepEqual(prefix.values,[5]);assert.equal(prefix.completed,true);assert.deepEqual(outside,[2,3,99]);live.complete();
});
test('RCM outer completion preserves admitted work and inner completion advances queue',()=>{
 const outer=new Subject<number>(),a=new Subject<string>(),b=new Subject<string>();
 const projects:number[]=[],values:string[]=[],done:string[]=[];
 outer.pipe(concatMap(n=>{projects.push(n);return n===1?a:b})).subscribe({next:v=>values.push(v),complete:()=>done.push('complete')});
 outer.next(1);outer.next(2);outer.complete();assert.deepEqual(projects,[1]);assert.deepEqual(done,[]);
 a.next('a');a.complete();assert.deepEqual(projects,[1,2]);assert.deepEqual(done,[]);
 b.next('b');b.complete();assert.deepEqual(values,['a','b']);assert.deepEqual(done,['complete']);
});
test('RCM notifier completion without next does not stop or open a gate',()=>{
 const data=new Subject<number>(),control=new Subject<void>();
 const taken:number[]=[],skipped:number[]=[],done:string[]=[];
 data.pipe(takeUntil(control)).subscribe({next:v=>taken.push(v),complete:()=>done.push('take')});
 data.pipe(skipUntil(control)).subscribe({next:v=>skipped.push(v),complete:()=>done.push('skip')});
 data.next(1);control.complete();data.next(2);
 assert.deepEqual(taken,[1,2]);assert.deepEqual(skipped,[]);assert.deepEqual(done,[]);
 data.complete();assert.deepEqual(done,['take','skip']);
});
test('RCM completion hook differs from teardown cleanup',()=>{
 const events:string[]=[];
 for(const mode of ['complete','error','cancel']){
  const s=new Subject<number>();
  const sub=s.pipe(tap({complete:()=>events.push(mode+':hook')}),finalize(()=>events.push(mode+':cleanup'))).subscribe({error:()=>{}});
  if(mode==='complete')s.complete();else if(mode==='error')s.error(new Error('failed'));else sub.unsubscribe();
 }
 assert.deepEqual(events,['complete:hook','complete:cleanup','error:cleanup','cancel:cleanup']);
});

test('OP-07 empty completion vs silent open source and payload presence',()=>{
 const read=(source:any)=>{const values:unknown[]=[],errors:unknown[]=[];let completed=false;source.subscribe({next:(v:unknown)=>values.push(v),error:(e:unknown)=>errors.push(e),complete:()=>completed=true});return {values,errors,completed}};
 assert.deepEqual(read(EMPTY.pipe(defaultIfEmpty('d'))),{values:['d'],errors:[],completed:true});
 assert.deepEqual(read(EMPTY.pipe(defaultIfEmpty(undefined))),{values:[undefined],errors:[],completed:true});
 const empty=read(EMPTY.pipe(throwIfEmpty()));assert.equal(empty.completed,false);assert.equal(empty.values.length,0);assert.ok(empty.errors[0] instanceof EmptyError);
 for(const v of [undefined,null,false,0,[]]){
  const expected={values:[v],errors:[],completed:true};
  assert.deepEqual(read(of(v).pipe(defaultIfEmpty('d'))),expected);
  assert.deepEqual(read(of(v).pipe(throwIfEmpty())),expected);
 }
 const scheduler=new TestScheduler((a,b)=>assert.deepEqual(a,b));
 scheduler.run(({cold,expectObservable,expectSubscriptions})=>{
  const a=cold('-----|'),b=cold('----------'),c=cold('----------');
  expectObservable(a.pipe(defaultIfEmpty('d'))).toBe('-----(d|)');
  expectObservable(b.pipe(defaultIfEmpty('d')),'----!').toBe('-----');
  expectObservable(c.pipe(throwIfEmpty()),'----!').toBe('-----');
  expectSubscriptions(a.subscriptions).toBe('^----!');expectSubscriptions(b.subscriptions).toBe('^---!');expectSubscriptions(c.subscriptions).toBe('^---!');
 });
});
test('OP-07 empty contract factory is lazy, per connection, and never runs on source failure or cancellation',()=>{
 const generated=new Error('empty'),sourceFailure=new Error('source'),factoryFailure=new Error('factory');
 let calls=0;const op=throwIfEmpty(()=>{calls++;return generated}),errors:unknown[]=[];
 assert.equal(calls,0);
 EMPTY.pipe(op).subscribe({error:e=>errors.push(e)});EMPTY.pipe(op).subscribe({error:e=>errors.push(e)});
 of(1).pipe(op).subscribe();
 throwError(()=>sourceFailure).pipe(op).subscribe({error:e=>errors.push(e)});
 const sub=NEVER.pipe(op).subscribe();sub.unsubscribe();
 EMPTY.pipe(throwIfEmpty(()=>{throw factoryFailure})).subscribe({error:e=>errors.push(e)});
 assert.equal(calls,2);assert.deepEqual(errors,[generated,generated,sourceFailure,factoryFailure]);
});
test('OP-07 default and suffix do not replace source errors or cancellation',()=>{
 const failure=new Error('source');
 for(const op of [defaultIfEmpty('d'),endWith('s')]){
  const values:unknown[]=[],errors:unknown[]=[];let complete=false;
  const s=new Subject<number>();s.pipe(op).subscribe({next:v=>values.push(v),error:e=>errors.push(e),complete:()=>complete=true});
  s.error(failure);assert.deepEqual(values,[]);assert.deepEqual(errors,[failure]);assert.equal(complete,false);
  const live=new Subject<number>(),out:unknown[]=[];const sub=live.pipe(op).subscribe(v=>out.push(v));sub.unsubscribe();live.complete();assert.deepEqual(out,[]);
 }
});
test('OP-07 startWith prefix precedes source activation and may prevent it',()=>{
 const events:string[]=[];
 const source=defer(()=>{events.push('connect');return of('data')});
 const out=source.pipe(startWith('p','q'));
 assert.deepEqual(events,[]);
 out.subscribe(v=>events.push(v));assert.deepEqual(events,['p','q','connect','data']);
 events.length=0;
 out.pipe(take(1)).subscribe(v=>events.push(v));assert.deepEqual(events,['p']);
 events.length=0;out.subscribe(v=>events.push(v));assert.deepEqual(events,['p','q','connect','data']);
 const arr=[1,2];const values:unknown[]=[];EMPTY.pipe(startWith(arr)).subscribe(v=>values.push(v));assert.equal(values[0],arr);
});
test('OP-07 endWith suffix activation follows normal completion, not every teardown',()=>{
 const values:unknown[]=[],s=new Subject<number>();let done=false;
 s.pipe(endWith('x','y')).subscribe({next:v=>values.push(v),complete:()=>done=true});
 s.next(1);assert.deepEqual(values,[1]);assert.equal(done,false);
 s.complete();assert.deepEqual(values,[1,'x','y']);assert.equal(done,true);
 const empty:unknown[]=[];EMPTY.pipe(endWith('x','y')).subscribe(v=>empty.push(v));assert.deepEqual(empty,['x','y']);
 const failure=new Error('failed'),events:unknown[]=[];
 throwError(()=>failure).pipe(startWith('p')).subscribe({next:v=>events.push(v),error:e=>events.push(e)});assert.deepEqual(events,['p',failure]);
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable,expectSubscriptions})=>{
  const a=cold('-a-b-|'),b=cold('-a-b-|');
  expectObservable(a.pipe(startWith('p'))).toBe('pa-b-|');
  expectObservable(b.pipe(endWith('s'))).toBe('-a-b-(s|)');
  expectSubscriptions(a.subscriptions).toBe('^----!');expectSubscriptions(b.subscriptions).toBe('^----!');
 });
});
test('OP-07 timeout each deadline resets, replacement starts after original teardown',()=>{
 const scheduler=new TestScheduler((a,b)=>assert.deepEqual(a,b));
 scheduler.run(({cold,expectObservable,expectSubscriptions})=>{
  const original=cold('-a--------b-|'),fallback=cold('--x|');
  expectObservable(original.pipe(timeout({each:5,scheduler,with:()=>fallback}))).toBe('-a------x|');
  expectSubscriptions(original.subscriptions).toBe('^-----!');
  expectSubscriptions(fallback.subscriptions).toBe('------^--!');
 });
 const s=new TestScheduler((a,b)=>assert.deepEqual(a,b)),events:string[]=[];
 s.run(({cold,expectObservable})=>{
  const original=cold('-a----------').pipe(finalize(()=>events.push('source-teardown')));
  expectObservable(original.pipe(timeout({each:4,scheduler:s,with:()=>{events.push('factory');return of('f')}}))).toBe('-a---(f|)');
 });assert.deepEqual(events,['source-teardown','factory']);
});
test('OP-07 timeout first-only, absolute Date and separate first/each policies',()=>{
 const s=new TestScheduler((a,b)=>assert.deepEqual(a,b));
 s.run(({cold,expectObservable,expectSubscriptions})=>{
  const a=cold('-a--------b-|'),b=cold('-----a|'),c=cold('---a--------b-|');
  expectObservable(a.pipe(timeout({first:3,scheduler:s,with:()=>of('f')}))).toBe('-a--------b-|');
  expectObservable(b.pipe(timeout({first:new Date(3),scheduler:s,with:()=>of('f')}))).toBe('---(f|)');
  expectObservable(c.pipe(timeout({first:4,each:3,scheduler:s,with:()=>of('f')}))).toBe('---a--(f|)');
  expectSubscriptions(b.subscriptions).toBe('^--!');
  expectSubscriptions(c.subscriptions).toBe('^-----!');
 });
 assert.throws(()=>timeout({}),TypeError);
});
test('OP-07 timeout completion, error and downstream cancellation cancel scheduled work',()=>{
 const s=new TestScheduler((a,b)=>assert.deepEqual(a,b)),failure=new Error('source');let calls=0;
 s.run(({cold,expectObservable,expectSubscriptions})=>{
  const a=cold('--|'),b=cold('--#',undefined,failure),c=cold('----------'),d=cold('-a-|');
  const config={each:5,scheduler:s,with:()=>{calls++;return of('f')}};
  expectObservable(a.pipe(timeout(config))).toBe('--|');
  expectObservable(b.pipe(timeout(config))).toBe('--#',undefined,failure);
  expectObservable(c.pipe(timeout(config)),'---!').toBe('----');
  expectObservable(d.pipe(timeout(config))).toBe('-a-|');
  expectSubscriptions(c.subscriptions).toBe('^--!');
 });assert.equal(calls,0);
 const values:unknown[]=[];of(1,2).pipe(timeout(10)).subscribe(v=>values.push(v));assert.deepEqual(values,[1,2]);
});
test('OP-07 timeout diagnostic characterization: lastValue cleared before reporting despite seen values',()=>{
 const s=new TestScheduler((a,b)=>assert.deepEqual(a,b)),errors:unknown[]=[],infos:unknown[]=[],frames:number[]=[],values:unknown[]=[];
 s.run(({cold})=>{
  const a=cold('-a---------',{a:7}),b=cold('-a---------',{a:7});
  a.pipe(timeout({each:4,scheduler:s,meta:'default'})).subscribe({next:v=>values.push(v),error:e=>{errors.push(e);frames.push(s.now())}});
  b.pipe(timeout({each:4,scheduler:s,meta:'fallback',with:info=>{infos.push(info);return of(9)}})).subscribe(v=>values.push(v));
 });
 assert.equal(errors.length,1);assert.ok(errors[0] instanceof TimeoutError);assert.deepEqual(frames,[5]);
 assert.deepEqual((errors[0] as TimeoutError).info,{meta:'default',seen:1,lastValue:null});
 assert.deepEqual(infos,[{meta:'fallback',seen:1,lastValue:null}]);assert.deepEqual(values,[7,7,9]);
});
test('OP-07 replacement source is not monitored by original timeout; fallback factory failure propagates',()=>{
 const s=new TestScheduler((a,b)=>assert.deepEqual(a,b)),failure=new Error('factory');
 s.run(({cold,expectObservable,expectSubscriptions})=>{
  const a=cold('----------'),b=cold('------x|');
  expectObservable(a.pipe(timeout({each:3,scheduler:s,with:()=>b}))).toBe('---------x|');
  expectSubscriptions(a.subscriptions).toBe('^--!');expectSubscriptions(b.subscriptions).toBe('---^------!');
  expectObservable(NEVER.pipe(timeout({first:3,scheduler:s,with:()=>{throw failure}}))).toBe('---#',undefined,failure);
 });
});

test('OP-08 four All strategies share a time scale but differ in connection lifetimes',()=>{
 const scheduler=new TestScheduler((a,b)=>assert.deepEqual(a,b));
 scheduler.run(({cold,expectObservable,expectSubscriptions})=>{
  const cases=[
   [mergeAll(),'--x-zy-|','^-----!','---^---!'],
   [switchAll(),'--x-z--|','^--!','---^---!'],
   [concatAll(),'--x--y-z--|','^-----!','------^---!'],
   [exhaustAll(),'--x--y-|','^-----!',[]]
  ];
  for(const [op,expected,aSub,bSub] of cases){
   const a=cold('--x--y|'),b=cold('-z--|');
   const outer=cold('a--b---|',{a,b});
   expectObservable(outer.pipe(op)).toBe(expected);
   expectSubscriptions(outer.subscriptions).toBe('^------!');
   expectSubscriptions(a.subscriptions).toBe(aSub);
   expectSubscriptions(b.subscriptions).toBe(bSub);
  }
 });
});
test('OP-08 finite merge capacity queues inner descriptions and drains after outer completion',()=>{
 const s=new TestScheduler((a,b)=>assert.deepEqual(a,b));
 s.run(({cold,expectObservable,expectSubscriptions})=>{
  const a=cold('----x|'),b=cold('--y|'),c=cold('-z|');
  const outer=cold('abc|',{a,b,c});
  expectObservable(outer.pipe(mergeAll(2))).toBe('---yxz|');
  expectSubscriptions(outer.subscriptions).toBe('^--!');
  expectSubscriptions(a.subscriptions).toBe('^----!');
  expectSubscriptions(b.subscriptions).toBe('-^--!');
  expectSubscriptions(c.subscriptions).toBe('----^-!');
 });
});
test('OP-08 pending hot inputs are not observed until their connection is admitted',()=>{
 const outer=new Subject<any>(),active=new Subject<number>(),pending=new Subject<number>(),values:number[]=[];
 let done=false;outer.pipe(concatAll()).subscribe({next:v=>values.push(v),complete:()=>done=true});
 outer.next(active);outer.next(pending);pending.next(7);active.next(1);outer.complete();
 assert.deepEqual(values,[1]);assert.equal(done,false);
 active.complete();pending.next(8);pending.complete();
 assert.deepEqual(values,[1,8]);assert.equal(done,true);
});
test('OP-08 upstream map constructs busy or queued inputs earlier than fused projection',()=>{
 const log=(fused:boolean,mode:'queue'|'ignore')=>{
  const events:string[]=[],outer=new Subject<number>(),a=new Subject<number>(),b=new Subject<number>();
  const project=(n:number)=>{events.push('project'+n);return defer(()=>{events.push('connect'+n);return n===1?a:b})};
  const out=fused?outer.pipe(mode==='queue'?concatMap(project):exhaustMap(project)):outer.pipe(map(project),mode==='queue'?concatAll():exhaustAll());
  const sub=out.subscribe();outer.next(1);outer.next(2);const before=[...events];a.complete();const after=[...events];sub.unsubscribe();return {before,after};
 };
 assert.deepEqual(log(true,'queue'),{before:['project1','connect1'],after:['project1','connect1','project2','connect2']});
 assert.deepEqual(log(false,'queue'),{before:['project1','connect1','project2'],after:['project1','connect1','project2','connect2']});
 assert.deepEqual(log(true,'ignore'),{before:['project1','connect1'],after:['project1','connect1']});
 assert.deepEqual(log(false,'ignore'),{before:['project1','connect1','project2'],after:['project1','connect1','project2']});
});
test('OP-08 switchAll cancels before connecting; map(project) evaluates before supersession',()=>{
 const log=(fused:boolean)=>{
  const events:string[]=[],outer=new Subject<number>();
  const project=(n:number)=>{events.push('project'+n);return defer(()=>{events.push('connect'+n);return NEVER.pipe(finalize(()=>events.push('close'+n)))})};
  const out=fused?outer.pipe(switchMap(project)):outer.pipe(map(project),switchAll());
  const sub=out.subscribe();outer.next(1);outer.next(2);const before=[...events];sub.unsubscribe();return {before,after:events};
 };
 const a=log(true),b=log(false);
 assert.deepEqual(a.before,['project1','connect1','close1','project2','connect2']);
 assert.deepEqual(b.before,['project1','connect1','project2','close1','connect2']);
 assert.equal(a.after.at(-1),'close2');assert.equal(b.after.at(-1),'close2');
});
test('OP-08 outer completion preserves current inner and does not admit discarded inputs',()=>{
 for(const op of [mergeAll(),switchAll(),concatAll(),exhaustAll()]){
  const outer=new Subject<any>(),inner=new Subject<number>(),values:number[]=[];let complete=false;
  outer.pipe(op).subscribe({next:v=>values.push(v),complete:()=>complete=true});
  outer.next(inner);outer.complete();assert.equal(complete,false);
  inner.next(1);inner.complete();assert.deepEqual(values,[1]);assert.equal(complete,true);
 }
 let connected=0;const outer=new Subject<any>(),inner=new Subject<number>();
 outer.pipe(exhaustAll()).subscribe();outer.next(inner);
 outer.next(defer(()=>{connected++;return of(2)}));inner.complete();outer.complete();assert.equal(connected,0);
});
test('OP-08 error and cancellation tear down owned active connections and abandon queued inputs',()=>{
 const failure=new Error('outer or inner failed');
 for(const op of [mergeAll(1),switchAll(),concatAll(),exhaustAll()]){
  for(const mode of ['outer-error','inner-error','cancel']){
   const outer=new Subject<any>(),inner=new Subject<number>(),errors:unknown[]=[],teardown:string[]=[];
   const sub=outer.pipe(op).subscribe({error:e=>errors.push(e)});
   outer.next(inner.pipe(finalize(()=>teardown.push('inner'))));
   if(mode==='outer-error')outer.error(failure);else if(mode==='inner-error')inner.error(failure);else sub.unsubscribe();
   assert.deepEqual(teardown,['inner']);assert.deepEqual(errors,mode==='cancel'?[]:[failure]);
   assert.equal(sub.closed,true);
  }
 }
 let connected=0;
 const outer=new Subject<any>(),active=new Subject<number>(),sub=outer.pipe(concatAll()).subscribe();
 outer.next(active);outer.next(defer(()=>{connected++;return of(2)}));sub.unsubscribe();active.complete();outer.complete();assert.equal(connected,0);
});
test('OP-08 combineLatestAll waits for outer completion then all first values',()=>{
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable,expectSubscriptions})=>{
  const a=cold('--x--y|'),b=cold('-u----v--|'),outer=cold('-a-b-|',{a,b});
  expectObservable(outer.pipe(combineLatestAll())).toBe('-------p--qr--|',{p:['x','u'],q:['y','u'],r:['y','v']});
  expectSubscriptions(outer.subscriptions).toBe('^----!');
  expectSubscriptions(a.subscriptions).toBe('-----^-----!');
  expectSubscriptions(b.subscriptions).toBe('-----^--------!');
 });
});
test('OP-08 combineLatestAll does not capture pre-barrier hot values and retains completed latest values',()=>{
 const outer=new Subject<any>(),a=new Subject<number>(),b=new Subject<number>(),values:number[][]=[];let complete=false;
 outer.pipe(combineLatestAll()).subscribe({next:v=>values.push(v),complete:()=>complete=true});
 outer.next(a);a.next(1);outer.next(b);b.next(2);assert.deepEqual(values,[]);
 outer.complete();b.next(20);assert.deepEqual(values,[]);a.next(10);a.complete();b.next(21);b.complete();
 assert.deepEqual(values,[[10,20],[10,21]]);assert.notEqual(values[0],values[1]);assert.equal(complete,true);
});
test('OP-08 combineLatestAll empty inner prevents readiness but does not short-circuit remaining inputs',()=>{
 const s=new TestScheduler((a,b)=>assert.deepEqual(a,b));
 s.run(({cold,expectObservable,expectSubscriptions})=>{
  const empty=cold('|'),never=cold('----------'),finite=cold('-a-|');
  expectObservable(of(empty,never).pipe(combineLatestAll()),'-----!').toBe('------');
  expectSubscriptions(empty.subscriptions).toBe('(^!)');expectSubscriptions(never.subscriptions).toBe('^----!');
  expectObservable(of(EMPTY,finite).pipe(combineLatestAll())).toBe('---|');
  expectSubscriptions(finite.subscriptions).toBe('^--!');
  expectObservable(EMPTY.pipe(combineLatestAll())).toBe('|');
 });
});
test('OP-08 combineLatestAll collection cancellation and failure prevent inner activation',()=>{
 let connects=0;const input=defer(()=>{connects++;return of(1)}),failure=new Error('outer failure'),errors:unknown[]=[];
 const a=new Subject<any>(),b=new Subject<any>();
 const sub=a.pipe(combineLatestAll()).subscribe();a.next(input);sub.unsubscribe();a.complete();
 b.pipe(combineLatestAll()).subscribe({error:e=>errors.push(e)});b.next(input);b.error(failure);
 assert.equal(connects,0);assert.deepEqual(errors,[failure]);
});
test('OP-08 combineLatestAll synchronous subscription order, projection and inner failure',()=>{
 const values:number[][]=[],projected:number[]=[],errors:unknown[]=[];
 of(of(1,2),of(10,20)).pipe(combineLatestAll()).subscribe(v=>values.push(v));
 assert.deepEqual(values,[[2,10],[2,20]]);
 of(of(1,2),of(10,20)).pipe(combineLatestAll((a,b)=>a+b)).subscribe(v=>projected.push(v));
 assert.deepEqual(projected,[12,22]);
 const failure=new Error('projection or inner');
 of(of(1),of(2)).pipe(combineLatestAll(()=>{throw failure})).subscribe({error:e=>errors.push(e)});
 let closed=0;of(NEVER.pipe(finalize(()=>closed++)),throwError(()=>failure)).pipe(combineLatestAll()).subscribe({error:e=>errors.push(e)});
 assert.deepEqual(errors,[failure,failure]);assert.equal(closed,1);
});

test('OP-09 five fixed coordination policies share a virtual time scale',()=>{
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable,expectSubscriptions})=>{
  const p={p:['a','x'],q:['b','x'],r:['b','y']};
  const cases=[
   [combineLatestWith,'---p-q-r----|',p,'^---------!','^-----------!'],
   [withLatestFrom,'-----q----|',p,'^---------!','^---------!'],
   [zipWith,'---p---r--|',p,'^---------!','^---------!'],
   [mergeWith,'-a-x-b-y----|',undefined,'^---------!','^-----------!'],
   [concatWith,'-a---b-------x---y----|',undefined,'^---------!','----------^-----------!']
  ];
  for(const [op,expected,values,aSub,bSub] of cases){
   const a=cold('-a---b----|'),b=cold('---x---y----|');
   expectObservable(a.pipe(op(b))).toBe(expected,values);
   expectSubscriptions(a.subscriptions).toBe(aSub);expectSubscriptions(b.subscriptions).toBe(bSub);
  }
 });
});
test('OP-09 latest combination trigger ownership, readiness and fresh tuples',()=>{
 const a=new Subject<number>(),b=new Subject<number>(),symmetric:number[][]=[],primary:number[][]=[];
 a.pipe(combineLatestWith(b)).subscribe(v=>symmetric.push(v));
 a.pipe(withLatestFrom(b)).subscribe(v=>primary.push(v));
 a.next(1);a.next(2);assert.deepEqual(symmetric,[]);assert.deepEqual(primary,[]);
 b.next(10);b.next(20);assert.deepEqual(symmetric,[[2,10],[2,20]]);assert.deepEqual(primary,[]);
 a.next(3);b.next(30);a.next(4);
 assert.deepEqual(symmetric,[[2,10],[2,20],[3,20],[3,30],[4,30]]);
 assert.deepEqual(primary,[[3,20],[4,30]]);
 assert.notEqual(symmetric[0],symmetric[1]);assert.notEqual(primary[0],primary[1]);
 a.complete();b.complete();
});
test('OP-09 completed latest value remains usable; primary termination owns withLatestFrom',()=>{
 const a=new Subject<number>(),b=new Subject<number>(),values:number[][]=[],done:string[]=[];
 a.pipe(combineLatestWith(b)).subscribe({next:v=>values.push(v),complete:()=>done.push('all')});
 a.pipe(withLatestFrom(b)).subscribe({next:v=>values.push(v),complete:()=>done.push('primary')});
 b.next(9);b.complete();a.next(1);a.next(2);
 assert.deepEqual(values,[[1,9],[1,9],[2,9],[2,9]]);assert.deepEqual(done,[]);
 a.complete();assert.deepEqual(done,['all','primary']);
 const c=new Subject<number>(),d=new Subject<number>(),latest:number[][]=[],ended:string[]=[];
 c.pipe(combineLatestWith(d)).subscribe({next:v=>latest.push(v),complete:()=>ended.push('all')});
 c.pipe(withLatestFrom(d)).subscribe({complete:()=>ended.push('primary')});
 c.next(5);c.complete();assert.deepEqual(ended,['primary']);d.next(6);d.complete();
 assert.deepEqual(latest,[[5,6]]);assert.deepEqual(ended,['primary','all']);
});
test('OP-09 zip drains a completed input buffer and then cancels the remaining peer',()=>{
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable,expectSubscriptions})=>{
  const a=cold('-a-b-|'),b=cold('----x---y---z-|');
  expectObservable(a.pipe(zipWith(b))).toBe('----p---(q|)',{p:['a','x'],q:['b','y']});
  expectSubscriptions(a.subscriptions).toBe('^----!');
  expectSubscriptions(b.subscriptions).toBe('^-------!');
  const c=cold('-a-b-|'),d=cold('----x---y---z-|');
  expectObservable(c.pipe(combineLatestWith(d))).toBe('----p---q---r-|',{p:['b','x'],q:['b','y'],r:['b','z']});
  expectSubscriptions(d.subscriptions).toBe('^-------------!');
 });
});
test('OP-09 zip pairs by position across three inputs and never reuses a consumed value',()=>{
 const values:unknown[]=[];
 of(1,2,3).pipe(zipWith([10,20],of('a','b','c'))).subscribe(v=>values.push(v));
 assert.deepEqual(values,[[1,10,'a'],[2,20,'b']]);
});
test('OP-09 empty and never reveal different readiness and completion policies',()=>{
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable,expectSubscriptions})=>{
  const a=cold('----------'),b=cold('----------'),c=cold('----------'),d=cold('----------');
  expectObservable(EMPTY.pipe(combineLatestWith(a)),'-----!').toBe('------');expectSubscriptions(a.subscriptions).toBe('^----!');
  expectObservable(b.pipe(withLatestFrom(EMPTY)),'-----!').toBe('------');expectSubscriptions(b.subscriptions).toBe('^----!');
  expectObservable(c.pipe(zipWith(EMPTY))).toBe('|');expectSubscriptions(c.subscriptions).toBe('(^!)');
  expectObservable(EMPTY.pipe(mergeWith(d)),'-----!').toBe('------');expectSubscriptions(d.subscriptions).toBe('^----!');
  const e=cold('--|'),f=cold('----------');
  expectObservable(e.pipe(withLatestFrom(f))).toBe('--|');expectSubscriptions(f.subscriptions).toBe('^-!');
 });
});
test('OP-09 synchronous connection order is source-first or auxiliary-first, not atomic',()=>{
 const trace=(op:any)=>{
  const events:string[]=[],make=(name:string,values:number[])=>defer(()=>{events.push('connect:'+name);return of(...values).pipe(tap(v=>events.push(name+':'+v)))});
  const a=make('a',[1,2]),b=make('b',[10,20]),values:unknown[]=[];
  a.pipe(op(b)).subscribe(v=>values.push(v));return {events,values};
 };
 assert.deepEqual(trace(combineLatestWith),{events:['connect:a','a:1','a:2','connect:b','b:10','b:20'],values:[[2,10],[2,20]]});
 assert.deepEqual(trace(withLatestFrom),{events:['connect:b','b:10','b:20','connect:a','a:1','a:2'],values:[[1,20],[2,20]]});
 assert.deepEqual(trace(mergeWith).values,[1,2,10,20]);
 assert.deepEqual(trace(concatWith).values,[1,2,10,20]);
});
test('OP-09 concat advances only on normal completion and loses preconnection live values',()=>{
 const a=new Subject<number>(),b=new Subject<number>(),values:number[]=[],events:string[]=[];
 const sub=a.pipe(concatWith(defer(()=>{events.push('connect:b');return b}))).subscribe({next:v=>values.push(v),complete:()=>events.push('done')});
 b.next(90);a.next(1);assert.deepEqual(events,[]);a.complete();assert.deepEqual(events,['connect:b']);b.next(2);b.complete();
 assert.deepEqual(values,[1,2]);assert.deepEqual(events,['connect:b','done']);assert.equal(sub.closed,true);
 let connected=0;const next=defer(()=>{connected++;return of(2)}),failure=new Error('first failed');
 throwError(()=>failure).pipe(concatWith(next)).subscribe({error:e=>assert.equal(e,failure)});
 const cancel=NEVER.pipe(concatWith(next)).subscribe();cancel.unsubscribe();assert.equal(connected,0);
});
test('OP-09 error and cancellation release all owned active connections',()=>{
 const failure=new Error('input failed');
 for(const op of [combineLatestWith,withLatestFrom,zipWith,mergeWith]){
  for(const mode of ['primary','auxiliary','cancel']){
   const a=new Subject<number>(),b=new Subject<number>(),closed:string[]=[],errors:unknown[]=[];
   const sub=a.pipe(finalize(()=>closed.push('a')),op(b.pipe(finalize(()=>closed.push('b'))))).subscribe({error:e=>errors.push(e)});
   if(mode==='primary')a.error(failure);else if(mode==='auxiliary')b.error(failure);else sub.unsubscribe();
   assert.deepEqual(closed.sort(),['a','b']);assert.deepEqual(errors,mode==='cancel'?[]:[failure]);assert.equal(sub.closed,true);
  }
 }
 const error=new Error('projection');const errors:unknown[]=[];
 of(1).pipe(withLatestFrom(of(2),()=>{throw error})).subscribe({error:e=>errors.push(e)});
 assert.deepEqual(errors,[error]);
});
test('OP-09 closed-output subscription attempts differ across coordination operators',()=>{
 const failure=new Error('sync failure');
 const trace=(op:any,auxiliaryFirst=false)=>{
  const events:string[]=[],bad=throwError(()=>failure),other=defer(()=>{events.push('later-connect');return of(1)}),errors:unknown[]=[];
  const source=auxiliaryFirst?other:bad,aux=auxiliaryFirst?bad:other;
  source.pipe(op(aux)).subscribe({error:e=>errors.push(e)});assert.deepEqual(errors,[failure]);return events;
 };
 assert.deepEqual(trace(combineLatestWith),['later-connect']);
 assert.deepEqual(trace(withLatestFrom,true),['later-connect']);
 assert.deepEqual(trace(zipWith),[]);
 assert.deepEqual(trace(mergeWith),[]);
 assert.deepEqual(trace(concatWith),[]);
});
test('OP-09 zero additional inputs characterize tuple, forwarding and no-ready variants',()=>{
 const read=(source:any)=>{const values:unknown[]=[];let complete=false;source.subscribe({next:v=>values.push(v),complete:()=>complete=true});return {values,complete}};
 const source=of(1,2);
 assert.deepEqual(read(source.pipe(combineLatestWith())),{values:[[1],[2]],complete:true});
 assert.deepEqual(read(source.pipe(zipWith())),{values:[[1],[2]],complete:true});
 assert.deepEqual(read(source.pipe(mergeWith())),{values:[1,2],complete:true});
 assert.deepEqual(read(source.pipe(concatWith())),{values:[1,2],complete:true});
 assert.deepEqual(read(source.pipe(withLatestFrom())),{values:[],complete:true});
});
test('OP-09 sole array argument parsing is different for combineLatestWith',()=>{
 const values:unknown[]=[],errors:unknown[]=[];
 of(7).pipe(combineLatestWith([1,2])).subscribe({next:v=>values.push(v),error:e=>errors.push(e)});
 assert.deepEqual(values,[]);assert.equal(errors.length,1);assert.ok(errors[0] instanceof TypeError);
 of(7).pipe(combineLatestWith([])).subscribe(v=>values.push(v));
 of(7).pipe(combineLatestWith(from([1,2]))).subscribe(v=>values.push(v));
 of(7).pipe(withLatestFrom([1,2])).subscribe(v=>values.push(v));
 of(7).pipe(zipWith([1,2])).subscribe(v=>values.push(v));
 assert.deepEqual(values,[[7],[7,1],[7,2],[7,2],[7,1]]);
});

test('OP-10 mergeScan overlapping work reads same state; serial admission reads committed result',()=>{
 const run=(cap:number)=>{
  const source=new Subject<number>(),a=new Subject<number>(),b=new Subject<number>(),reads:number[][]=[],out:number[]=[];let done=false;
  source.pipe(mergeScan((state,n,i)=>{reads.push([state,n,i]);return n===1?a:b},0,cap)).subscribe({next:v=>out.push(v),complete:()=>done=true});
  source.next(1);source.next(2);source.complete();
  const before=reads.map(r=>[...r]);
  a.next(10);a.complete();b.next(20);b.complete();
  return {before,reads,out,done};
 };
 assert.deepEqual(run(Infinity),{before:[[0,1,0],[0,2,1]],reads:[[0,1,0],[0,2,1]],out:[10,20],done:true});
 assert.deepEqual(run(1),{before:[[0,1,0]],reads:[[0,1,0],[10,2,1]],out:[10,20],done:true});
});
test('OP-10 mergeScan overwrite follows arrival, not outer order; state commits before output',()=>{
 const source=new Subject<number>(),a=new Subject<number>(),b=new Subject<number>(),reads:number[]=[],out:number[]=[];
 source.pipe(mergeScan((state,n)=>{reads.push(state);return n===1?a:n===2?b:EMPTY},0)).subscribe(v=>out.push(v));
 source.next(1);source.next(2);b.next(20);a.next(10);source.next(3);
 assert.deepEqual(reads,[0,0,10]);assert.deepEqual(out,[20,10]);a.complete();b.complete();source.complete();
 // A later admitted input observes the last committed inner next even before that inner completes.
 const src=new Subject<number>(),inner=new Subject<number>(),seen:number[]=[];
 const sub=src.pipe(mergeScan((state,n)=>{seen.push(state);return n===1?inner:EMPTY},0)).subscribe();
 src.next(1);inner.next(7);src.next(2);assert.deepEqual(seen,[0,7]);sub.unsubscribe();
});
test('OP-10 switchScan supersession retains committed state and closes old inner before projecting',()=>{
 const source=new Subject<number>(),a=new Subject<number>(),b=new Subject<number>(),events:string[]=[],out:number[]=[];let done=false;
 source.pipe(switchScan((state,n)=>{events.push('project:'+state+':'+n);return n===1?a.pipe(finalize(()=>events.push('close:a'))):b},0)).subscribe({next:v=>out.push(v),complete:()=>done=true});
 source.next(1);a.next(5);source.next(2);a.next(99);source.complete();assert.equal(done,false);
 b.next(8);b.complete();
 assert.deepEqual(events,['project:0:1','close:a','project:5:2']);assert.deepEqual(out,[5,8]);assert.equal(done,true);
});
test('OP-10 state seeds are not emitted or cloned; empty inner preserves state per connection',()=>{
 const seed={total:0},reads:unknown[]=[],out:unknown[]=[];
 for(const op of [mergeScan((state:any,n:number)=>{reads.push(state);return n===1?EMPTY:of({total:n})},seed,1),switchScan((state:any,n:number)=>{reads.push(state);return n===1?EMPTY:of({total:n})},seed)]){
  const stream=of(1,2,3).pipe(op);
  stream.subscribe(v=>out.push(v));stream.subscribe(v=>out.push(v));
  EMPTY.pipe(op).subscribe(v=>out.push(v));
 }
 assert.equal(reads.length,12);for(const i of [0,1,3,4,6,7,9,10])assert.equal(reads[i],seed);
 for(const i of [2,5,8,11])assert.deepEqual(reads[i],{total:2});
 assert.deepEqual(out,Array.from({length:4},()=>[{total:2},{total:3}]).flat());
});
test('OP-10 feedback work failure and cancellation close active inner; no final seed flush',()=>{
 const failure=new Error('failed');
 for(const make of [mergeScan,switchScan]){
  let closed=0;const errors:unknown[]=[],values:unknown[]=[];
  const source=new Subject<number>(),inner=new Subject<number>();
  const sub=source.pipe(make((s:number,n:number)=>inner.pipe(finalize(()=>closed++)),0)).subscribe({next:v=>values.push(v),error:e=>errors.push(e)});
  source.next(1);inner.next(7);source.error(failure);assert.equal(sub.closed,true);assert.equal(closed,1);assert.deepEqual(values,[7]);assert.deepEqual(errors,[failure]);
  of(1).pipe(make(()=>{throw failure},0)).subscribe({error:e=>errors.push(e)});
  of(1).pipe(make(()=>throwError(()=>failure),0)).subscribe({error:e=>errors.push(e)});
  assert.deepEqual(errors,[failure,failure,failure]);
  const cancel=of(1).pipe(make(()=>NEVER.pipe(finalize(()=>closed++)),0)).subscribe();cancel.unsubscribe();assert.equal(closed,2);
 }
});
test('OP-10 expand recursively admits roots and children; capacity changes admission order',()=>{
 const run=(cap:number)=>{const values:number[]=[],indices:number[]=[],done:boolean[]=[];
  of(1).pipe(expand((v,i)=>{indices.push(i);return v===1?of(2,3):v===2?of(4):EMPTY},cap)).subscribe({next:v=>values.push(v),complete:()=>done.push(true)});
  return {values,indices,done};
 };
 assert.deepEqual(run(Infinity),{values:[1,2,4,3],indices:[0,1,2,3],done:[true]});
 assert.deepEqual(run(1),{values:[1,2,3,4],indices:[0,1,2,3],done:[true]});
 assert.deepEqual(run(0),run(Infinity));
});
test('OP-10 expand source completion waits for recursive frontier and cancellation abandons pending',()=>{
 const source=new Subject<number>(),inner=new Subject<number>(),out:number[]=[],projects:number[]=[];let done=false;
 source.pipe(expand(v=>{projects.push(v);return v===1?inner:EMPTY},1)).subscribe({next:v=>out.push(v),complete:()=>done=true});
 source.next(1);source.complete();inner.next(2);assert.deepEqual(out,[1]);assert.equal(done,false);
 inner.complete();assert.deepEqual(out,[1,2]);assert.deepEqual(projects,[1,2]);assert.equal(done,true);
 const a=new Subject<number>(),b=new Subject<number>(),seen:number[]=[],p:number[]=[];
 const sub=a.pipe(expand(v=>{p.push(v);return b},1)).subscribe(v=>seen.push(v));a.next(1);b.next(2);sub.unsubscribe();b.complete();a.complete();
 assert.deepEqual(seen,[1]);assert.deepEqual(p,[1]);
});
test('OP-10 expand early-close characterization: emitted root can still invoke project after take closes',()=>{
 const events:string[]=[];
 of(1,2).pipe(expand(v=>{events.push('project:'+v);return EMPTY}),take(1)).subscribe({next:v=>events.push('next:'+v),complete:()=>events.push('done')});
 assert.deepEqual(events,['next:1','done','project:1']);
});
test('OP-10 groupBy emits descriptor before first value; groups multicast without default replay',()=>{
 const src=new Subject<number>(),groups:any[]=[],events:string[]=[],first:number[]=[],second:number[]=[],late:number[]=[];
 src.pipe(groupBy(v=>v%2)).subscribe({next:g=>{groups.push(g);events.push('group:'+g.key);if(g.key===1){g.subscribe(v=>{first.push(v);events.push('value:'+v)});g.subscribe(v=>second.push(v))}},complete:()=>events.push('outer:done')});
 src.next(1);src.next(2);src.next(3);groups[0].subscribe((v:number)=>late.push(v));src.next(5);src.complete();
 assert.deepEqual(groups.map(g=>g.key),[1,0]);assert.deepEqual(first,[1,3,5]);assert.deepEqual(second,[1,3,5]);assert.deepEqual(late,[5]);assert.deepEqual(events,['group:1','value:1','group:0','value:3','value:5','outer:done']);
 let connections=0;const groups$=defer(()=>{connections++;return of(1)}).pipe(groupBy(v=>v));const descriptors:unknown[]=[];
 groups$.subscribe(g=>descriptors.push(g));groups$.subscribe(g=>descriptors.push(g));assert.equal(connections,2);assert.notEqual(descriptors[0],descriptors[1]);
});
test('OP-10 groupBy active group subscriptions retain source after outer close',()=>{
 const src=new Subject<number>(),events:string[]=[],one:number[]=[],two:number[]=[];let g1:any,g2:any;
 const outer=src.pipe(finalize(()=>events.push('source:close')),groupBy(()=>0)).subscribe(g=>{g1=g.subscribe(v=>one.push(v));g2=g.subscribe(v=>two.push(v))});
 src.next(1);outer.unsubscribe();assert.deepEqual(events,[]);src.next(2);g1.unsubscribe();assert.deepEqual(events,[]);src.next(3);g2.unsubscribe();assert.deepEqual(events,['source:close']);src.next(4);
 assert.deepEqual(one,[1,2]);assert.deepEqual(two,[1,2,3]);
});
test('OP-10 groupBy duration next and complete close group and allow same key recreation',()=>{
 const source=new Subject<number>(),controls:Subject<void>[]=[],groups:{values:number[],done:boolean}[]=[];
 source.pipe(groupBy(()=>0,{duration:()=>{const c=new Subject<void>();controls.push(c);return c}})).subscribe(g=>{const entry={values:[] as number[],done:false};groups.push(entry);g.subscribe({next:v=>entry.values.push(v),complete:()=>entry.done=true})});
 source.next(1);controls[0].next();source.next(2);controls[1].complete();source.next(3);source.complete();
 assert.deepEqual(groups,[{values:[1],done:true},{values:[2],done:true},{values:[3],done:true}]);
 const values:number[]=[],closed:number[]=[];
 of(1,2).pipe(groupBy(()=>0,{duration:()=>EMPTY})).subscribe(g=>g.subscribe({next:v=>values.push(v),complete:()=>closed.push(1)}));assert.deepEqual(values,[]);assert.deepEqual(closed,[1,1]);
});
test('OP-10 groupBy duration error is group-local; source and selector failure propagate to groups',()=>{
 const source=new Subject<number>(),control=new Subject<void>(),failure=new Error('failed'),outerErrors:unknown[]=[],groupErrors:unknown[]=[],values:number[]=[];
 source.pipe(groupBy(v=>v%2,{duration:g=>g.key===1?control:NEVER})).subscribe({next:g=>g.subscribe({next:v=>values.push(v),error:e=>groupErrors.push(e)}),error:e=>outerErrors.push(e)});
 source.next(1);source.next(2);control.error(failure);assert.deepEqual(groupErrors,[failure]);assert.deepEqual(outerErrors,[]);source.next(4);source.complete();assert.deepEqual(values,[1,2,4]);
 const src=new Subject<number>(),errs:unknown[]=[],outErrs:unknown[]=[];
 src.pipe(groupBy(v=>{if(v===2)throw failure;return v})).subscribe({next:g=>g.subscribe({error:e=>errs.push(e)}),error:e=>outErrs.push(e)});
 src.next(1);src.next(2);assert.deepEqual(errs,[failure]);assert.deepEqual(outErrs,[failure]);
});
test('OP-10 groupBy custom connector replays group-local state and keys use SameValueZero',()=>{
 const groups:any[]=[];of(NaN,NaN,0,-0).pipe(groupBy(v=>v,{connector:()=>new ReplaySubject<number>(1)})).subscribe(g=>groups.push(g));
 assert.equal(groups.length,2);assert.ok(Number.isNaN(groups[0].key));assert.equal(groups[1].key,0);
 const last:number[]=[];for(const g of groups)g.subscribe((v:number)=>last.push(v));assert.equal(last.length,2);assert.ok(Number.isNaN(last[0]));assert.ok(Object.is(last[1],-0));
});
test('OP-10 zipAll waits for outer completion, drains completed FIFO then closes peer',()=>{
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable,expectSubscriptions})=>{
  const a=cold('-a-b-|'),b=cold('----x---y---z-|'),outer=cold('-a-b-|',{a,b});
  expectObservable(outer.pipe(zipAll())).toBe('---------p---(q|)',{p:['a','x'],q:['b','y']});
  expectSubscriptions(outer.subscriptions).toBe('^----!');expectSubscriptions(a.subscriptions).toBe('-----^----!');expectSubscriptions(b.subscriptions).toBe('-----^-------!');
 });
});
test('OP-10 zipAll and combineLatestAll differ on empty plus never after barrier',()=>{
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable,expectSubscriptions})=>{
  const a=cold('----------'),b=cold('----------');
  expectObservable(of(a,EMPTY).pipe(zipAll())).toBe('|');expectSubscriptions(a.subscriptions).toBe('(^!)');
  expectObservable(of(b,EMPTY).pipe(combineLatestAll()),'-----!').toBe('------');expectSubscriptions(b.subscriptions).toBe('^----!');
  expectObservable(EMPTY.pipe(zipAll())).toBe('|');
 });
});
test('OP-10 zipAll collection cancellation/error prevent activation; projection and inner failure propagate',()=>{
 let connects=0;const input=defer(()=>{connects++;return of(1)}),failure=new Error('failed'),errors:unknown[]=[];
 const a=new Subject<any>(),b=new Subject<any>();const sub=a.pipe(zipAll()).subscribe();a.next(input);sub.unsubscribe();a.complete();
 b.pipe(zipAll()).subscribe({error:e=>errors.push(e)});b.next(input);b.error(failure);assert.equal(connects,0);assert.deepEqual(errors,[failure]);
 const values:number[]=[];of(of(1,2),of(10,20)).pipe(zipAll((x,y)=>x+y)).subscribe(v=>values.push(v));assert.deepEqual(values,[11,22]);
 of(of(1),of(2)).pipe(zipAll(()=>{throw failure})).subscribe({error:e=>errors.push(e)});
 let closed=0;of(NEVER.pipe(finalize(()=>closed++)),throwError(()=>failure)).pipe(zipAll()).subscribe({error:e=>errors.push(e)});
 assert.deepEqual(errors,[failure,failure,failure]);assert.equal(closed,1);
});


test('OP-11 buffer: control next releases empty or populated batch; complete alone does not',()=>{
 const src=new Subject<number>(),close=new Subject<void>(),batches:number[][]=[];let done=false;
 src.pipe(buffer(close)).subscribe({next:b=>batches.push(b),complete:()=>done=true});
 close.next();src.next(1);close.next();src.next(2);close.complete();assert.deepEqual(batches,[[],[1]]);assert.equal(done,false);
 src.complete();assert.deepEqual(batches,[[],[1],[2]]);assert.equal(done,true);
});
test('OP-11 buffer: synchronous data connects first and normal completion flushes even empty',()=>{
 const out:number[][]=[];of(1,2).pipe(buffer(of(0))).subscribe(b=>out.push(b));assert.deepEqual(out,[[1,2]]);
 const empty:unknown[]=[];EMPTY.pipe(buffer(NEVER)).subscribe(b=>empty.push(b));assert.deepEqual(empty,[[]]);
});
test('OP-11 bufferCount: adjacent batches and partial final, no phantom empty',()=>{
 const collect=(values:number[],n:number,s?:number)=>{const out:number[][]=[];from(values).pipe(bufferCount(n,s)).subscribe(b=>out.push(b));return out};
 assert.deepEqual(collect([1,2,3,4,5],2),[[1,2],[3,4],[5]]);
 assert.deepEqual(collect([1,2,3,4],2),[[1,2],[3,4]]);
 assert.deepEqual(collect([],2),[]);
});
test('OP-11 bufferCount: overlap and gaps are membership policies',()=>{
 const collect=(size:number,stride:number)=>{const out:number[][]=[];of(1,2,3,4,5).pipe(bufferCount(size,stride)).subscribe(b=>out.push(b));return out};
 assert.deepEqual(collect(3,2),[[1,2,3],[3,4,5],[5]]);
 assert.deepEqual(collect(2,3),[[1,2],[4,5]]);
});
test('OP-11 bufferTime: scheduled overlap and final active arrays including empty',()=>{
 const s=new TestScheduler((a,b)=>assert.deepEqual(a,b));
 s.run(({flush})=>{const src=new Subject<number>(),out:Array<[number,number[]]>=[];src.pipe(bufferTime(5,3,Infinity,s)).subscribe(b=>out.push([s.frame,b]));
 s.schedule(()=>src.next(1),1);s.schedule(()=>src.next(2),4);s.schedule(()=>src.next(3),7);s.schedule(()=>src.complete(),10);flush();
 assert.deepEqual(out,[[5,[1,2]],[8,[2,3]],[10,[3]],[10,[]]]);});
});
test('OP-11 bufferTime: max-size restarts duration in default mode',()=>{
 const s=new TestScheduler((a,b)=>assert.deepEqual(a,b));
 s.run(({flush})=>{const src=new Subject<number>(),out:Array<[number,number[]]>=[];src.pipe(bufferTime(5,null,2,s)).subscribe(b=>out.push([s.frame,b]));
 s.schedule(()=>src.next(1),1);s.schedule(()=>src.next(2),2);s.schedule(()=>src.next(3),6);s.schedule(()=>src.complete(),8);flush();
 assert.deepEqual(out,[[2,[1,2]],[7,[3]],[8,[]]]);});
});
test('OP-11 bufferTime: independent creation and size cap can leave a gap',()=>{
 const s=new TestScheduler((a,b)=>assert.deepEqual(a,b));
 s.run(({flush})=>{const src=new Subject<number>(),out:Array<[number,number[]]>=[];src.pipe(bufferTime(5,10,2,s)).subscribe(b=>out.push([s.frame,b]));
 s.schedule(()=>src.next(1),1);s.schedule(()=>src.next(2),2);s.schedule(()=>src.next(3),3);s.schedule(()=>src.next(4),11);s.schedule(()=>src.complete(),12);flush();
 assert.deepEqual(out,[[2,[1,2]],[12,[4]]]);});
});
test('OP-11 bufferTime: cancellation removes timer and discards unfinished batch',()=>{
 const s=new TestScheduler((a,b)=>assert.deepEqual(a,b));
 s.run(({flush})=>{const src=new Subject<number>(),out:number[][]=[];let teardown=0;const sub=src.pipe(finalize(()=>teardown++),bufferTime(5,s)).subscribe(b=>out.push(b));
 s.schedule(()=>src.next(1),1);s.schedule(()=>sub.unsubscribe(),2);flush();assert.deepEqual(out,[]);assert.equal(teardown,1);});
});
test('OP-11 bufferToggle: opening scopes overlap, close independently, ignore complete and gaps',()=>{
 const src=new Subject<number>(),open=new Subject<string>(),a=new Subject<void>(),b=new Subject<void>(),out:number[][]=[];
 src.pipe(bufferToggle(open,k=>k==='a'?a:b)).subscribe(x=>out.push(x));
 src.next(0);open.next('a');src.next(1);open.next('b');src.next(2);a.next();src.next(3);b.complete();open.complete();
 assert.deepEqual(out,[[1,2]]);src.next(4);src.complete();assert.deepEqual(out,[[1,2],[2,3,4]]);
});
test('OP-11 bufferToggle: zero active buffers, empty closing completion, synchronous closing next',()=>{
 const none:unknown[]=[],pending:unknown[]=[],immediate:unknown[]=[];
 of(1,2).pipe(bufferToggle(EMPTY,()=>NEVER)).subscribe(b=>none.push(b));
 of(1,2).pipe(bufferToggle(of(1),()=>EMPTY)).subscribe(b=>pending.push(b));
 of(1,2).pipe(bufferToggle(of(1),()=>of(0))).subscribe(b=>immediate.push(b));
 assert.deepEqual(none,[]);assert.deepEqual(pending,[[1,2]]);assert.deepEqual(immediate,[[]]);
});
test('OP-11 bufferWhen: regenerate control, ignore closing completion without next',()=>{
 const src=new Subject<number>(),controls:Subject<void>[]=[],out:number[][]=[];
 src.pipe(bufferWhen(()=>{const c=new Subject<void>();controls.push(c);return c})).subscribe(b=>out.push(b));
 assert.equal(controls.length,1);src.next(1);controls[0].next();assert.equal(controls.length,2);controls[0].next();
 src.next(2);controls[1].complete();src.next(3);assert.deepEqual(out,[[1]]);src.complete();assert.deepEqual(out,[[1],[2,3]]);
});
test('OP-11 bufferWhen: bounded synchronous renewals before data and EMPTY closer',()=>{
 let calls=0;const out:number[][]=[],empty:number[][]=[];
 of(1,2).pipe(bufferWhen(()=>++calls<=2?of(0):NEVER)).subscribe(b=>out.push(b));
 of(1,2).pipe(bufferWhen(()=>EMPTY)).subscribe(b=>empty.push(b));
 assert.equal(calls,3);assert.deepEqual(out,[[],[],[1,2]]);assert.deepEqual(empty,[[1,2]]);
});
test('OP-11 buffering: errors and explicit cancellation do not flush; subscriptions own independent arrays',()=>{
 const fail=new Error('failure');const src=new Subject<number>(),ctrl=new Subject<void>(),errs:unknown[]=[],out:number[][]=[];let closed=0;
 src.pipe(buffer(ctrl.pipe(finalize(()=>closed++)))).subscribe({next:b=>out.push(b),error:e=>errs.push(e)});
 src.next(1);ctrl.error(fail);assert.deepEqual(out,[]);assert.deepEqual(errs,[fail]);assert.equal(closed,1);
 const src2=new Subject<number>(),ctl2=new Subject<void>();const sub=src2.pipe(buffer(ctl2)).subscribe(b=>out.push(b));src2.next(2);sub.unsubscribe();ctl2.next();src2.complete();assert.deepEqual(out,[]);
 const a:number[][]=[],b:number[][]=[],description=of(1,2).pipe(bufferCount(3));description.subscribe(v=>a.push(v));description.subscribe(v=>b.push(v));assert.deepEqual(a,b);assert.notEqual(a[0],b[0]);
 const sourceError:unknown[]=[],selectorError:unknown[]=[];
 const src3=new Subject<number>();src3.pipe(bufferCount(3)).subscribe({next:v=>out.push(v),error:e=>sourceError.push(e)});src3.next(3);src3.error(fail);
 of(1).pipe(bufferWhen(()=>{throw fail})).subscribe({error:e=>selectorError.push(e)});
 of(1).pipe(bufferToggle(of(0),()=>{throw fail})).subscribe({error:e=>selectorError.push(e)});
 assert.deepEqual(out,[]);assert.deepEqual(sourceError,[fail]);assert.deepEqual(selectorError,[fail,fail]);
});

test('OP-12 window exposes live chunks at opening, while buffer releases arrays at closing',()=>{
 const data=new Subject<number>(),signal=new Subject<void>(),trace:string[]=[],batches:number[][]=[];
 data.pipe(window(signal)).subscribe({next:w=>{trace.push('open');w.subscribe({next:v=>trace.push('value:'+v),complete:()=>trace.push('close')})},complete:()=>trace.push('outer:done')});
 data.pipe(buffer(signal)).subscribe(b=>batches.push(b));
 assert.deepEqual(trace,['open']);data.next(1);assert.deepEqual(trace,['open','value:1']);assert.deepEqual(batches,[]);
 signal.next();assert.deepEqual(trace,['open','value:1','close','open']);assert.deepEqual(batches,[[1]]);
 data.next(2);signal.complete();data.next(3);data.complete();
 assert.deepEqual(trace,['open','value:1','close','open','value:2','value:3','close','outer:done']);assert.deepEqual(batches,[[1],[2,3]]);
});
test('OP-12 window local sharing, late observation and independent outer executions',()=>{
 const data=new Subject<number>(),control=new Subject<void>(),groups:any[]=[],a:number[]=[],b:number[]=[],late:number[]=[];
 const outer=data.pipe(window(control)).subscribe(w=>groups.push(w));
 groups[0].subscribe((v:number)=>a.push(v));groups[0].subscribe((v:number)=>b.push(v));data.next(1);
 groups[0].subscribe((v:number)=>late.push(v));data.next(2);control.next();data.next(3);
 assert.deepEqual(a,[1,2]);assert.deepEqual(b,[1,2]);assert.deepEqual(late,[2]);assert.equal(groups.length,2);assert.ok(!(groups[0] instanceof Subject));assert.ok(groups[1] instanceof Subject);
 data.complete();assert.equal(outer.closed,true);
 let connects=0;const source=defer(()=>{connects++;return of(1)}).pipe(window(NEVER));const windows:unknown[]=[];
 source.subscribe(w=>windows.push(w));source.subscribe(w=>windows.push(w));assert.equal(connects,2);assert.notEqual(windows[0],windows[1]);
});
test('OP-12 windowCount initial and trailing empty chunks differ from count batches',()=>{
 const collect=(values:number[],size:number,stride?:number)=>{const out:number[][]=[];from(values).pipe(windowCount(size,stride),mergeMap(w=>w.pipe(toArray()))).subscribe(v=>out.push(v));return out};
 assert.deepEqual(collect([],2),[[]]);assert.deepEqual(collect([1,2,3,4],2),[[1,2],[3,4],[]]);
 assert.deepEqual(collect([1,2,3,4,5],2),[[1,2],[3,4],[5]]);
 const batches:number[][]=[];of(1,2,3,4).pipe(bufferCount(2)).subscribe(v=>batches.push(v));assert.deepEqual(batches,[[1,2],[3,4]]);
});
test('OP-12 windowCount overlap, gap and descriptor ordering',()=>{
 const run=(size:number,stride:number)=>{const out:number[][]=[];of(1,2,3,4,5,6).pipe(windowCount(size,stride)).subscribe(w=>{const v:number[]=[];out.push(v);w.subscribe(x=>v.push(x))});return out};
 assert.deepEqual(run(3,2),[[1,2,3],[3,4,5],[5,6],[]]);
 assert.deepEqual(run(2,3),[[1,2],[4,5],[]]);
 const events:string[]=[];of(1,2).pipe(windowCount(2)).subscribe({next:w=>{events.push('open');w.subscribe({next:v=>events.push('v'+v),complete:()=>events.push('close')})},complete:()=>events.push('done')});
 assert.deepEqual(events,['open','v1','v2','close','open','close','done']);
});
test('OP-12 windowTime independent scheduled overlap and empty active final chunk',()=>{
 const s=new TestScheduler((a,b)=>assert.deepEqual(a,b));
 s.run(({flush})=>{const src=new Subject<number>(),windows:{open:number,values:number[],close?:number}[]=[];
 src.pipe(windowTime(5,3,Infinity,s)).subscribe(w=>{const r={open:s.frame,values:[] as number[],close:undefined as number|undefined};windows.push(r);w.subscribe({next:v=>r.values.push(v),complete:()=>r.close=s.frame})});
 s.schedule(()=>src.next(1),1);s.schedule(()=>src.next(2),4);s.schedule(()=>src.next(3),7);s.schedule(()=>src.complete(),10);flush();
 assert.deepEqual(windows,[{open:0,values:[1,2],close:5},{open:3,values:[2,3],close:8},{open:6,values:[3],close:10},{open:9,values:[],close:10}]);});
});
test('OP-12 windowTime cap restarts duration or leaves gap with independent openings',()=>{
 const run=(interval:number|null)=>{const s=new TestScheduler((a,b)=>assert.deepEqual(a,b)),out:Array<[number,number[],number?]>=[];
 s.run(({flush})=>{const src=new Subject<number>();src.pipe(windowTime(5,interval,2,s)).subscribe(w=>{const entry:[number,number[],number?]=[s.frame,[]];out.push(entry);w.subscribe({next:v=>entry[1].push(v),complete:()=>entry[2]=s.frame})});
 s.schedule(()=>src.next(1),1);s.schedule(()=>src.next(2),2);s.schedule(()=>src.next(3),3);s.schedule(()=>src.next(4),6);s.schedule(()=>src.complete(),8);flush();});return out};
 assert.deepEqual(run(null),[[0,[1,2],2],[2,[3,4],6],[6,[],8]]);
 assert.deepEqual(run(10),[[0,[1,2],2]]);
});
test('OP-12 windowToggle opening and per-chunk closing controls, overlap and ignored control completion',()=>{
 const src=new Subject<number>(),open=new Subject<string>(),a=new Subject<void>(),b=new Subject<void>(),windows:{values:number[],done:boolean}[]=[];
 src.pipe(windowToggle(open,k=>k==='a'?a:b)).subscribe(w=>{const e={values:[] as number[],done:false};windows.push(e);w.subscribe({next:v=>e.values.push(v),complete:()=>e.done=true})});
 src.next(0);open.next('a');src.next(1);open.next('b');src.next(2);a.next();src.next(3);b.complete();open.complete();src.next(4);
 assert.deepEqual(windows,[{values:[1,2],done:true},{values:[2,3,4],done:false}]);src.complete();assert.equal(windows[1].done,true);
});
test('OP-12 windowToggle empty closing completion is ignored; immediate next closes empty',()=>{
 const run=(open:any,closer:any)=>{const out:number[][]=[];of(1,2).pipe(windowToggle(open,()=>closer),mergeMap(w=>w.pipe(toArray()))).subscribe(v=>out.push(v));return out};
 assert.deepEqual(run(EMPTY,NEVER),[]);assert.deepEqual(run(of(0),EMPTY),[[1,2]]);assert.deepEqual(run(of(0),of(0)),[[]]);
});
test('OP-12 windowWhen control next AND complete renew; bufferWhen completion does not renew',()=>{
 const run=(op:any)=>{const src=new Subject<number>(),controls:Subject<void>[]=[],chunks:number[][]=[],closed:number[]=[];
 const selector=()=>{const c=new Subject<void>();controls.push(c);return c};
 const outer=src.pipe(op(selector)).subscribe(v=>{if(Array.isArray(v)){chunks.push(v)}else{const a:number[]=[];chunks.push(a);v.subscribe({next:(n:number)=>a.push(n),complete:()=>closed.push(1)})}});
 src.next(1);controls[0].complete();src.next(2);if(controls.length>1){controls[1].next();src.next(3);}src.complete();assert.equal(outer.closed,true);
 return {controls:controls.length,chunks,closed:closed.length};
 };
 assert.deepEqual(run(windowWhen),{controls:3,chunks:[[1],[2],[3]],closed:3});
 assert.deepEqual(run(bufferWhen),{controls:1,chunks:[[1,2]],closed:0});
});
test('OP-12 bounded synchronous windowWhen renewals on EMPTY and next before data',()=>{
 let calls=0;const out:number[][]=[];
 of(1,2).pipe(windowWhen(()=>{calls++;return calls===1?EMPTY:calls===2?of(0):NEVER}),mergeMap(w=>w.pipe(toArray()))).subscribe(v=>out.push(v));
 assert.equal(calls,3);assert.deepEqual(out,[[],[],[1,2]]);
});
test('OP-12 outer cancel stops source/control but does not send inner terminal; Subject disposal differs',()=>{
 const cases=[
  [()=>{const c=new Subject<void>();return [window(c),()=>c.observed]},true],
  [()=>[windowCount(10),()=>false],false],
  [()=>{const c=new Subject<void>();return [windowToggle(of(0),()=>c),()=>c.observed]},true],
  [()=>{const c=new Subject<void>();return [windowWhen(()=>c),()=>c.observed]},false]
 ] as const;
 for(const [make,disposed] of cases){
  const [op,controlObserved]=make() as [any,()=>boolean],src=new Subject<number>(),events:unknown[]=[],windows:any[]=[],innerSubs:any[]=[];let teardown=0;
  const outer=src.pipe(finalize(()=>teardown++),op).subscribe(w=>{windows.push(w);innerSubs.push(w.subscribe({next:(v:number)=>events.push(v),complete:()=>events.push('complete'),error:(e:unknown)=>events.push(e)}))});
  src.next(1);outer.unsubscribe();src.next(2);src.complete();
  assert.deepEqual(events,[1]);assert.equal(teardown,1);assert.equal(controlObserved(),false);assert.equal(innerSubs[0].closed,false);
  if(disposed)assert.throws(()=>windows[0].subscribe(),ObjectUnsubscribedError);
  else {const late=windows[0].subscribe({next:(v:unknown)=>events.push(v),complete:()=>events.push('late complete')});assert.equal(late.closed,false);late.unsubscribe();}
  innerSubs[0].unsubscribe();
 }
});
test('OP-12 windowTime cancellation cancels timers and leaves retained active window silent',()=>{
 const s=new TestScheduler((a,b)=>assert.deepEqual(a,b));s.run(({flush})=>{
 const src=new Subject<number>(),events:unknown[]=[],subs:any[]=[];let opens=0,teardown=0;
 const outer=src.pipe(finalize(()=>teardown++),windowTime(5,s)).subscribe(w=>{opens++;subs.push(w.subscribe({next:v=>events.push(v),complete:()=>events.push('complete')}))});
 s.schedule(()=>src.next(1),1);s.schedule(()=>outer.unsubscribe(),2);s.schedule(()=>src.next(3),7);flush();
 assert.equal(opens,1);assert.equal(teardown,1);assert.deepEqual(events,[1]);assert.equal(subs[0].closed,false);subs[0].unsubscribe();
 });
});
test('OP-12 windowToggle opening error differs from closing error with active chunk',()=>{
 const fail=new Error('control failure');
 const run=(openingFailure:boolean)=>{const src=new Subject<number>(),open=new Subject<void>(),close=new Subject<void>(),errors:unknown[]=[],innerErrors:unknown[]=[],windows:any[]=[],subs:any[]=[];
 const outer=src.pipe(windowToggle(open,()=>close)).subscribe({next:w=>{windows.push(w);subs.push(w.subscribe({error:e=>innerErrors.push(e)}))},error:e=>errors.push(e)});
 open.next();src.next(1);if(openingFailure)open.error(fail);else close.error(fail);
 assert.deepEqual(errors,[fail]);assert.equal(outer.closed,true);assert.equal(src.observed,false);assert.equal(close.observed,false);
 if(openingFailure){assert.deepEqual(innerErrors,[]);assert.equal(subs[0].closed,false);assert.throws(()=>windows[0].subscribe(),ObjectUnsubscribedError);subs[0].unsubscribe();}
 else {assert.deepEqual(innerErrors,[fail]);assert.equal(subs[0].closed,true);}
 };run(true);run(false);
});
test('OP-12 source failure errors active chunks and outer; selector failure does likewise for exposed windowWhen',()=>{
 const fail=new Error('failed');
 for(const op of [window(NEVER),windowCount(4),windowTime(10000),windowToggle(of(0),()=>NEVER),windowWhen(()=>NEVER)]){
  const src=new Subject<number>(),inner:unknown[]=[],outer:unknown[]=[];
  src.pipe(op).subscribe({next:w=>w.subscribe({error:e=>inner.push(e)}),error:e=>outer.push(e)});
  src.next(1);src.error(fail);assert.deepEqual(inner,[fail]);assert.deepEqual(outer,[fail]);
 }
 const e1:unknown[]=[],e2:unknown[]=[];NEVER.pipe(windowWhen(()=>{throw fail})).subscribe({next:w=>w.subscribe({error:e=>e1.push(e)}),error:e=>e2.push(e)});
 assert.deepEqual(e1,[fail]);assert.deepEqual(e2,[fail]);
});

test('OP-13 comparative virtual-time trace: quiet, leading, audit and trailing-only throttle',()=>{
 const run=(kind:string)=>{const s=new TestScheduler((a,b)=>assert.deepEqual(a,b)),events:Array<[number,string]>=[];s.run(({flush})=>{
  const src=new Subject<string>(),d=()=>timer(4,s);
  const op=kind==='debounce'?debounce(d):kind==='debounceTime'?debounceTime(4,s):kind==='throttle'?throttle(d):kind==='throttleTime'?throttleTime(4,s):kind==='audit'?audit(d):throttleTime(4,s,{leading:false,trailing:true});
  src.pipe(op).subscribe({next:v=>events.push([s.frame,v]),complete:()=>events.push([s.frame,'done'])});
  s.schedule(()=>src.next('a'),1);s.schedule(()=>src.next('b'),3);s.schedule(()=>src.next('c'),6);s.schedule(()=>src.complete(),12);flush();
 });return events};
 assert.deepEqual(run('debounce'),[[10,'c'],[12,'done']]);
 assert.deepEqual(run('debounceTime'),run('debounce'));
 assert.deepEqual(run('throttle'),[[1,'a'],[6,'c'],[12,'done']]);
 assert.deepEqual(run('throttleTime'),run('throttle'));
 assert.deepEqual(run('audit'),[[5,'b'],[10,'c'],[12,'done']]);
 assert.deepEqual(run('trailing'),[[5,'b'],[9,'c'],[12,'done']]);
});
test('OP-13 debounce replaces duration and pending value; control completion does not release',()=>{
 const src=new Subject<number>(),controls:Subject<void>[]=[],teardown:number[]=[],seen:number[]=[],out:number[]=[];let done=false;
 src.pipe(debounce(v=>{seen.push(v);const c=new Subject<void>();controls.push(c);return c.pipe(finalize(()=>teardown.push(v)))})).subscribe({next:v=>out.push(v),complete:()=>done=true});
 src.next(1);src.next(2);assert.deepEqual(teardown,[1]);controls[0].next();assert.deepEqual(out,[]);
 controls[1].complete();assert.deepEqual(out,[]);src.next(3);controls[2].next();assert.deepEqual(out,[3]);src.next(4);src.complete();
 assert.deepEqual(out,[3,4]);assert.deepEqual(seen,[1,2,3,4]);assert.deepEqual(teardown,[1,2,3,4]);assert.equal(done,true);
});
test('OP-13 debounceTime rechecks latest deadline and cancels scheduled work on completion or cancellation',()=>{
 const s=new TestScheduler((a,b)=>assert.deepEqual(a,b)),out:Array<[number,unknown]>=[];
 s.run(({flush})=>{const src=new Subject<number>();src.pipe(debounceTime(5,s)).subscribe({next:v=>out.push([s.frame,v]),complete:()=>out.push([s.frame,'done'])});
 s.schedule(()=>src.next(1),1);s.schedule(()=>src.next(2),4);s.schedule(()=>src.next(3),8);s.schedule(()=>src.next(4),15);s.schedule(()=>src.complete(),17);flush();
 assert.deepEqual(out,[[13,3],[17,4],[17,'done']]);});
 const s2=new TestScheduler((a,b)=>assert.deepEqual(a,b)),values:number[]=[];s2.run(({flush})=>{const src=new Subject<number>();const sub=src.pipe(debounceTime(5,s2)).subscribe(v=>values.push(v));s2.schedule(()=>src.next(1),1);s2.schedule(()=>sub.unsubscribe(),2);flush();});assert.deepEqual(values,[]);
});
test('OP-13 Data Source completion flushes debounce but waits for audit and trailing throttle',()=>{
 const run=(kind:string)=>{const s=new TestScheduler((a,b)=>assert.deepEqual(a,b)),events:Array<[number,unknown]>=[];s.run(({flush})=>{
  const src=new Subject<number>(),d=()=>timer(4,s);
  const op=kind==='debounce'?debounce(d):kind==='debounceTime'?debounceTime(4,s):kind==='audit'?audit(d):kind==='leading'?throttleTime(4,s):kind==='trailing'?throttle(d,{leading:false,trailing:true}):throttleTime(4,s,{leading:true,trailing:true});
  src.pipe(op).subscribe({next:v=>events.push([s.frame,v]),complete:()=>events.push([s.frame,'done'])});
  s.schedule(()=>src.next(1),1);s.schedule(()=>src.next(2),2);s.schedule(()=>src.complete(),3);flush();
 });return events};
 assert.deepEqual(run('debounce'),[[3,2],[3,'done']]);assert.deepEqual(run('debounceTime'),run('debounce'));
 assert.deepEqual(run('audit'),[[5,2],[5,'done']]);assert.deepEqual(run('trailing'),run('audit'));
 assert.deepEqual(run('leading'),[[1,1],[3,'done']]);assert.deepEqual(run('both'),[[1,1],[5,2],[5,'done']]);
});
test('OP-13 audit starts duration only on idle data; busy next replaces pending without selector call',()=>{
 const src=new Subject<number>(),controls:Subject<void>[]=[],selected:number[]=[],out:number[]=[];let done=false;
 src.pipe(audit(v=>{selected.push(v);const c=new Subject<void>();controls.push(c);return c})).subscribe({next:v=>out.push(v),complete:()=>done=true});
 src.next(1);src.next(2);assert.deepEqual(selected,[1]);controls[0].next();assert.deepEqual(out,[2]);assert.deepEqual(selected,[1]);
 src.next(3);src.next(4);src.complete();assert.equal(done,false);controls[1].next();assert.deepEqual(out,[2,4]);assert.deepEqual(selected,[1,3]);assert.equal(done,true);
});
test('OP-13 trailing throttle re-arms on emitted value; audit waits for data',()=>{
 const run=(kind:string)=>{const src=new Subject<number>(),selected:number[]=[],out:number[]=[],controls:Subject<void>[]=[];
 const selector=(v:number)=>{selected.push(v);const c=new Subject<void>();controls.push(c);return c};
 const sub=src.pipe(kind==='audit'?audit(selector):throttle(selector,{leading:false,trailing:true})).subscribe(v=>out.push(v));
 src.next(1);src.next(2);controls[0].next();const afterFirst=[...selected];src.next(3);const afterData=[...selected];controls[1].next();const afterSecond=[...selected];sub.unsubscribe();return {out,afterFirst,afterData,afterSecond};};
 assert.deepEqual(run('audit'),{out:[2,3],afterFirst:[1],afterData:[1,3],afterSecond:[1,3]});
 assert.deepEqual(run('throttle'),{out:[2,3],afterFirst:[1,2],afterData:[1,2],afterSecond:[1,2,3]});
});
test('OP-13 throttle four flag combinations with fixed and selected control',()=>{
 const run=(fixed:boolean,leading:boolean,trailing:boolean)=>{const s=new TestScheduler((a,b)=>assert.deepEqual(a,b)),events:Array<[number,unknown]>=[];s.run(({flush})=>{
 const src=new Subject<number>(),cfg={leading,trailing};const op=fixed?throttleTime(4,s,cfg):throttle(()=>timer(4,s),cfg);
 src.pipe(op).subscribe({next:v=>events.push([s.frame,v]),complete:()=>events.push([s.frame,'done'])});
 s.schedule(()=>src.next(1),1);s.schedule(()=>src.next(2),3);s.schedule(()=>src.next(3),6);s.schedule(()=>src.complete(),8);flush();
 });return events};
 for(const fixed of [true,false]){
  assert.deepEqual(run(fixed,true,false),[[1,1],[6,3],[8,'done']]);
  assert.deepEqual(run(fixed,false,true),[[5,2],[9,3],[9,'done']]);
  assert.deepEqual(run(fixed,true,true),[[1,1],[5,2],[9,3],[9,'done']]);
  assert.deepEqual(run(fixed,false,false),[[8,'done']]);
 }
});
test('OP-13 control completion without next reopens throttle and audit, does not release trailing values',()=>{
 for(const op of [audit, (d:any)=>throttle(d,{leading:false,trailing:true})]){
  const src=new Subject<number>(),controls:Subject<void>[]=[],out:number[]=[];let done=false;
  src.pipe(op(()=>{const c=new Subject<void>();controls.push(c);return c})).subscribe({next:v=>out.push(v),complete:()=>done=true});
  src.next(1);src.next(2);controls[0].complete();assert.deepEqual(out,[]);src.next(3);assert.equal(controls.length,2);
  src.complete();assert.equal(done,false);controls[1].complete();assert.equal(done,true);assert.deepEqual(out,[]);
 }
 const src=new Subject<number>(),controls:Subject<void>[]=[],out:number[]=[];
 src.pipe(throttle(()=>{const c=new Subject<void>();controls.push(c);return c})).subscribe(v=>out.push(v));
 src.next(1);src.next(2);controls[0].complete();src.next(3);src.complete();assert.deepEqual(out,[1,3]);
});
test('OP-13 EMPTY and immediate-next controls give different releases; empty data invokes no selector',()=>{
 const read=(op:any)=>{const out:unknown[]=[];let done=false;of(1,2,3).pipe(op).subscribe({next:v=>out.push(v),complete:()=>done=true});return {out,done}};
 assert.deepEqual(read(debounce(()=>EMPTY)),{out:[3],done:true});
 assert.deepEqual(read(audit(()=>EMPTY)),{out:[],done:true});
 assert.deepEqual(read(throttle(()=>EMPTY)),{out:[1,2,3],done:true});
 assert.deepEqual(read(throttle(()=>EMPTY,{leading:false,trailing:true})),{out:[],done:true});
 for(const op of [debounce(()=>of(0)),audit(()=>of(0)),throttle(()=>of(0))])assert.deepEqual(read(op),{out:[1,2,3],done:true});
 let selected=0;for(const make of [debounce,throttle,audit])EMPTY.pipe(make(()=>{selected++;return NEVER})).subscribe();assert.equal(selected,0);
});
test('OP-13 NEVER control and pending source completion distinguish flush, drop and wait',()=>{
 const read=(op:any)=>{const out:unknown[]=[];let done=false;const sub=of(1,2).pipe(op).subscribe({next:v=>out.push(v),complete:()=>done=true});const result={out,done,closed:sub.closed};sub.unsubscribe();return result};
 assert.deepEqual(read(debounce(()=>NEVER)),{out:[2],done:true,closed:true});
 assert.deepEqual(read(throttle(()=>NEVER)),{out:[1],done:true,closed:true});
 assert.deepEqual(read(throttle(()=>NEVER,{trailing:true})),{out:[1],done:false,closed:false});
 assert.deepEqual(read(audit(()=>NEVER)),{out:[],done:false,closed:false});
 assert.deepEqual(read(throttle(()=>NEVER,{leading:false,trailing:false})),{out:[],done:true,closed:true});
});
test('OP-13 trailing throttle does not wait when no pending value exists',()=>{
 const s=new TestScheduler((a,b)=>assert.deepEqual(a,b)),events:Array<[number,unknown]>=[];s.run(({flush})=>{
 const src=new Subject<number>();src.pipe(throttleTime(20,s,{leading:true,trailing:true})).subscribe({next:v=>events.push([s.frame,v]),complete:()=>events.push([s.frame,'done'])});
 s.schedule(()=>src.next(1),1);s.schedule(()=>src.complete(),2);flush();});assert.deepEqual(events,[[1,1],[2,'done']]);
});
test('OP-13 errors and explicit cancellation discard pending latest and release controls',()=>{
 const failure=new Error('failed');for(const make of [debounce,audit,(d:any)=>throttle(d,{leading:false,trailing:true})]){
  for(const mode of ['source','control','cancel']){
   const src=new Subject<number>(),control=new Subject<void>(),out:unknown[]=[],errors:unknown[]=[];let finalized=0,done=false;
   const sub=src.pipe(make(()=>control.pipe(finalize(()=>finalized++)))).subscribe({next:v=>out.push(v),error:e=>errors.push(e),complete:()=>done=true});
   src.next(1);if(mode==='source')src.error(failure);else if(mode==='control')control.error(failure);else sub.unsubscribe();control.next();
   assert.deepEqual(out,[]);assert.deepEqual(errors,mode==='cancel'?[]:[failure]);assert.equal(finalized,1);assert.equal(done,false);assert.equal(sub.closed,true);
  }
  const errors:unknown[]=[];of(1).pipe(make(()=>{throw failure})).subscribe({error:e=>errors.push(e)});assert.deepEqual(errors,[failure]);
 }
});
test('OP-13 scheduled gates cancel timers without trailing flush on error or cancel',()=>{
 for(const kind of ['debounce','throttle'])for(const mode of ['error','cancel']){
  const s=new TestScheduler((a,b)=>assert.deepEqual(a,b)),out:unknown[]=[],errors:unknown[]=[],failure=new Error('failed');let done=false,closed=0;
  s.run(({flush})=>{const src=new Subject<number>(),op=kind==='debounce'?debounceTime(5,s):throttleTime(5,s,{leading:false,trailing:true});
   const sub=src.pipe(finalize(()=>closed++),op).subscribe({next:v=>out.push(v),error:e=>errors.push(e),complete:()=>done=true});
   s.schedule(()=>src.next(1),1);s.schedule(()=>mode==='error'?src.error(failure):sub.unsubscribe(),2);flush();
  });assert.deepEqual(out,[]);assert.deepEqual(errors,mode==='error'?[failure]:[]);assert.equal(done,false);assert.equal(closed,1);
 }
});
test('OP-13 pending value presence is notification based and state is per subscription',()=>{
 const op=debounce(()=>EMPTY),a:unknown[]=[],b:unknown[]=[];
 const src=of(undefined,null,false,0).pipe(op);src.subscribe(v=>a.push(v));src.subscribe(v=>b.push(v));assert.deepEqual(a,[0]);assert.deepEqual(b,[0]);
 const out:unknown[]=[];of(undefined).pipe(debounce(()=>NEVER)).subscribe(v=>out.push(v));assert.deepEqual(out,[undefined]);
 const source=new Subject<number>(),control=new Subject<void>(),first:number[]=[],second:number[]=[],description=source.pipe(audit(()=>control));
 const s1=description.subscribe(v=>first.push(v));source.next(1);const s2=description.subscribe(v=>second.push(v));control.next();assert.deepEqual(first,[1]);assert.deepEqual(second,[]);source.next(2);control.next();assert.deepEqual(first,[1,2]);assert.deepEqual(second,[2]);s1.unsubscribe();s2.unsubscribe();
});

test('OP-14 auditTime starts at first idle arrival; sampleTime is periodic from connection',()=>{
 const s=new TestScheduler((a,b)=>assert.deepEqual(a,b)),a:Array<[number,unknown]>=[],b:Array<[number,unknown]>=[];
 s.run(({flush})=>{const src=new Subject<number>();
  src.pipe(auditTime(5,s)).subscribe({next:v=>a.push([s.frame,v]),complete:()=>a.push([s.frame,'done'])});
  src.pipe(sampleTime(5,s)).subscribe({next:v=>b.push([s.frame,v]),complete:()=>b.push([s.frame,'done'])});
  for(const [t,v] of [[2,1],[4,2],[8,3],[12,4]])s.schedule(()=>src.next(v),t);
  s.schedule(()=>src.complete(),14);flush();
 });
 assert.deepEqual(a,[[7,2],[13,4],[14,'done']]);
 assert.deepEqual(b,[[5,2],[10,3],[14,'done']]);
});
test('OP-14 auditTime waits for pending timer on normal completion; no pending means immediate completion',()=>{
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable})=>{
  expectObservable(cold('-a-b-|').pipe(auditTime(5))).toBe('------(b|)');
  expectObservable(cold('---|').pipe(auditTime(5))).toBe('---|');
 });
});
test('OP-14 sample uses fresh occurrences, not distinct payload values, and never repeats stale values',()=>{
 const src=new Subject<unknown>(), control=new Subject<void>(),out:unknown[]=[];let done=false;
 src.pipe(sample(control)).subscribe({next:v=>out.push(v),complete:()=>done=true});
 control.next();src.next(undefined);control.next();control.next();src.next(0);src.next(0);control.next();src.next(0);control.next();src.next(null);control.next();src.next(false);src.complete();control.next();
 assert.deepEqual(out,[undefined,0,0,null]);assert.equal(done,true);
});
test('OP-14 sample connects data first; notifier completion does not release or terminate',()=>{
 const order:string[]=[],src=new Subject<number>(),control=new Subject<void>(),out:number[]=[];let done=false,controlEnds=0;
 defer(()=>{order.push('data');return src}).pipe(sample(defer(()=>{order.push('control');return control.pipe(finalize(()=>controlEnds++))}))).subscribe({next:v=>out.push(v),complete:()=>done=true});
 assert.deepEqual(order,['data','control']);src.next(1);control.complete();assert.equal(done,false);assert.deepEqual(out,[]);assert.equal(controlEnds,1);src.next(2);src.complete();assert.equal(done,true);assert.deepEqual(out,[]);
 const sync:number[]=[];of(1,2).pipe(sample(of(0))).subscribe(v=>sync.push(v));assert.deepEqual(sync,[]);
});
test('OP-14 sampleTime silent ticks and equal fresh values, completion drops unsampled value',()=>{
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable})=>{
  expectObservable(cold('--a----a------b-|',{a:3,b:4}).pipe(sampleTime(5))).toBe('-----a----a----b|',{a:3,b:4});
  expectObservable(cold('--a-|').pipe(sampleTime(5))).toBe('----|');
  expectObservable(cold('---|').pipe(sampleTime(5))).toBe('---|');
 });
});
test('OP-14 sampling error and cancellation tear down owned sources without flush',()=>{
 const failure=new Error('sample failure');
 for(const mode of ['data','control','cancel']){
  const src=new Subject<number>(),control=new Subject<void>(),out:number[]=[],errors:unknown[]=[];let done=false,dataEnds=0,controlEnds=0;
  const sub=src.pipe(finalize(()=>dataEnds++),sample(control.pipe(finalize(()=>controlEnds++)))).subscribe({next:v=>out.push(v),error:e=>errors.push(e),complete:()=>done=true});
  src.next(1);if(mode==='data')src.error(failure);else if(mode==='control')control.error(failure);else sub.unsubscribe();control.next();
  assert.deepEqual(out,[]);assert.deepEqual(errors,mode==='cancel'?[]:[failure]);assert.equal(done,false);assert.equal(dataEnds,1);assert.equal(controlEnds,1);
 }
});
test('OP-14 fixed delay preserves every occurrence and drains pending values on completion',()=>{
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable,expectSubscriptions})=>{
  const src=cold('-a-b-c-|');
  expectObservable(src.pipe(delay(5))).toBe('------a-b-(c|)');
  expectSubscriptions(src.subscriptions).toBe('^------!');
  expectObservable(cold('---|').pipe(delay(5))).toBe('---|');
 });
});
test('OP-14 absolute Date delay coalesces earlier arrivals, late arrival has zero positive wait',()=>{
 const s=new TestScheduler((a,b)=>assert.deepEqual(a,b)),out:Array<[number,unknown]>=[];
 s.run(({flush})=>{const src=new Subject<number>();src.pipe(delay(new Date(10),s)).subscribe({next:v=>out.push([s.frame,v]),complete:()=>out.push([s.frame,'done'])});
  s.schedule(()=>src.next(1),1);s.schedule(()=>src.next(2),3);s.schedule(()=>src.next(3),12);s.schedule(()=>src.complete(),13);flush();
 });
 assert.deepEqual(out,[[10,1],[10,2],[12,3],[13,'done']]);
});
test('OP-14 fixed delay clamps negative duration and past date; source error is immediate',()=>{
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable})=>{
  expectObservable(cold('-a-b-|').pipe(delay(-3))).toBe('-a-b-|');
  expectObservable(cold('-a-b-|').pipe(delay(new Date(-1)))).toBe('-a-b-|');
  expectObservable(cold('-a-b-#').pipe(delay(10))).toBe('-----#');
 });
});
test('OP-14 delayWhen independent controls can reorder, capture original payload and tear down after first next',()=>{
 const src=new Subject<string>(),controls:Subject<number>[]=[],indices:number[]=[],closed:number[]=[],out:string[]=[];let done=false;
 src.pipe(delayWhen((v,i)=>{indices.push(i);const c=new Subject<number>();controls.push(c);return c.pipe(finalize(()=>closed.push(i)))})).subscribe({next:v=>out.push(v),complete:()=>done=true});
 src.next('a');src.next('b');src.next('c');src.complete();assert.equal(done,false);assert.deepEqual(indices,[0,1,2]);
 controls[2].next(99);controls[2].next(100);controls[0].next(0);assert.equal(done,false);controls[1].next(1);
 assert.deepEqual(out,['c','a','b']);assert.deepEqual(closed,[2,0,1]);assert.equal(done,true);
});
test('OP-14 delayWhen EMPTY drops only its own occurrence; NEVER holds output open',()=>{
 const out:number[]=[];let done=false;
 of(1,2,3).pipe(delayWhen(v=>v===2?EMPTY:of('permit'))).subscribe({next:v=>out.push(v),complete:()=>done=true});
 assert.deepEqual(out,[1,3]);assert.equal(done,true);
 const neverOut:number[]=[];let neverDone=false;const sub=of(1,2).pipe(delayWhen(v=>v===1?NEVER:of(0))).subscribe({next:v=>neverOut.push(v),complete:()=>neverDone=true});
 assert.deepEqual(neverOut,[2]);assert.equal(neverDone,false);assert.equal(sub.closed,false);sub.unsubscribe();
 const src=new Subject<number>(),c=new Subject<void>();let end=false;const dropped:number[]=[];
 src.pipe(delayWhen(()=>c)).subscribe({next:v=>dropped.push(v),complete:()=>end=true});src.next(1);src.complete();assert.equal(end,false);c.complete();assert.equal(end,true);assert.deepEqual(dropped,[]);
});
test('OP-14 delayWhen errors and cancellation drop all pending values and release controls',()=>{
 const failure=new Error('delayWhen failure');
 for(const mode of ['data','control','selector','cancel']){
  const src=new Subject<number>(),controls:Subject<void>[]=[],out:number[]=[],errors:unknown[]=[];let done=false,ended=0;
  const sub=src.pipe(delayWhen(v=>{if(mode==='selector'&&v===3)throw failure;const c=new Subject<void>();controls.push(c);return c.pipe(finalize(()=>ended++))})).subscribe({next:v=>out.push(v),error:e=>errors.push(e),complete:()=>done=true});
  src.next(1);src.next(2);
  if(mode==='data')src.error(failure);else if(mode==='control')controls[0].error(failure);else if(mode==='selector')src.next(3);else sub.unsubscribe();
  controls.forEach(c=>c.next());assert.deepEqual(out,[]);assert.deepEqual(errors,mode==='cancel'?[]:[failure]);assert.equal(ended,2);assert.equal(done,false);
 }
});
test('OP-14 deprecated delayWhen subscription gate opens on next OR empty completion',()=>{
 for(const mode of ['next','complete','error','cancel']){
  const gate=new Subject<void>(),out:number[]=[],errors:unknown[]=[];let connects=0,done=false,gateEnds=0;const failure=new Error('gate failure');
  const sub=defer(()=>{connects++;return of(1,2)}).pipe(delayWhen(()=>of(0),gate.pipe(finalize(()=>gateEnds++)))).subscribe({next:v=>out.push(v),error:e=>errors.push(e),complete:()=>done=true});
  assert.equal(connects,0);
  if(mode==='next')gate.next();else if(mode==='complete')gate.complete();else if(mode==='error')gate.error(failure);else sub.unsubscribe();
  const open=mode==='next'||mode==='complete';assert.equal(connects,open?1:0);assert.deepEqual(out,open?[1,2]:[]);assert.equal(done,open);assert.deepEqual(errors,mode==='error'?[failure]:[]);assert.equal(gateEnds,1);
 }
});
test('OP-14 scheduled gates and shifts cancel pending tasks; each sample connection has own freshness state',()=>{
 for(const opName of ['auditTime','sampleTime','delay'])for(const mode of ['cancel','error']){
  const s=new TestScheduler((a,b)=>assert.deepEqual(a,b)),out:unknown[]=[],errors:unknown[]=[],failure=new Error('stop');let ended=0,done=false;
  s.run(({flush})=>{const src=new Subject<number>(),op=opName==='auditTime'?auditTime(5,s):opName==='sampleTime'?sampleTime(5,s):delay(5,s);
   const sub=src.pipe(finalize(()=>ended++),op).subscribe({next:v=>out.push(v),error:e=>errors.push(e),complete:()=>done=true});
   s.schedule(()=>src.next(1),1);s.schedule(()=>mode==='cancel'?sub.unsubscribe():src.error(failure),2);flush();
  });assert.deepEqual(out,[]);assert.deepEqual(errors,mode==='error'?[failure]:[]);assert.equal(ended,1);assert.equal(done,false);
 }
 const src=new Subject<number>(),notifier=new Subject<void>(),description=src.pipe(sample(notifier)),a:number[]=[],b:number[]=[];
 const first=description.subscribe(v=>a.push(v));src.next(1);const second=description.subscribe(v=>b.push(v));notifier.next();assert.deepEqual(a,[1]);assert.deepEqual(b,[]);src.next(2);notifier.next();assert.deepEqual(a,[1,2]);assert.deepEqual(b,[2]);first.unsubscribe();second.unsubscribe();
});

// OP-15 — measuring time, scheduling delivery/connection and source race.
test('OP-15 timeInterval measures first wait from connection and then adjacent intervals',()=>{
 const s=new TestScheduler((a,b)=>assert.deepEqual(a,b)),out:unknown[]=[];
 s.run(({cold,flush})=>{cold('-a--b-c|').pipe(timeInterval(s)).subscribe(v=>out.push([v.value,v.interval]));flush()});
 assert.deepEqual(out,[['a',1],['b',3],['c',2]]);
});
test('OP-15 timestamp reads once per next, not on connection or empty completion',()=>{
 let reads=0; const clock={now:()=>++reads*10},value={a:1},out:unknown[]=[];
 EMPTY.pipe(timestamp(clock)).subscribe();assert.equal(reads,0);
 of(value,value).pipe(timestamp(clock)).subscribe(v=>{assert.equal(v.value,value);out.push(v.timestamp)});
 assert.deepEqual(out,[10,20]);assert.equal(reads,2);
});
test('OP-15 timeInterval has per-connection state and reflects zero or negative clock delta',()=>{
 let reads=0;const clock={...queueScheduler,now:()=>[10,10,7,100,105,105][reads++],schedule:queueScheduler.schedule.bind(queueScheduler)};
 const out:number[]=[];const description=of(1,2).pipe(timeInterval(clock));
 description.subscribe(v=>out.push(v.interval));description.subscribe(v=>out.push(v.interval));
 assert.deepEqual(out,[0,-3,5,0]);
});
test('OP-15 observeOn connects immediately, schedules next and completion with source already torn down',()=>{
 const s=new TestScheduler((a,b)=>assert.deepEqual(a,b)),out:unknown[]=[];
 s.run(({flush})=>{defer(()=>{out.push(['connect',s.frame]);return of(1,2).pipe(finalize(()=>out.push(['teardown',s.frame])))}).pipe(observeOn(s,5)).subscribe({next:v=>out.push([v,s.frame]),complete:()=>out.push(['done',s.frame])});
 assert.deepEqual(out,[['connect',0],['teardown',0]]);flush()});
 assert.deepEqual(out,[['connect',0],['teardown',0],[1,5],[2,5],['done',5]]);
});
test('OP-15 observeOn schedules error unlike delay',()=>{
 const s=new TestScheduler((a,b)=>assert.deepEqual(a,b));
 s.run(({cold,expectObservable})=>{const src=cold('-a-b-#');expectObservable(src.pipe(observeOn(s,5))).toBe('------a-b-#');expectObservable(src.pipe(delay(5,s))).toBe('-----#')});
});
test('OP-15 observeOn cancellation drops pending next and terminal actions',()=>{
 const s=new TestScheduler((a,b)=>assert.deepEqual(a,b)),out:unknown[]=[];
 s.run(({flush})=>{const sub=of(1,2).pipe(observeOn(s,5)).subscribe({next:v=>out.push(v),complete:()=>out.push('done')});s.schedule(()=>sub.unsubscribe(),2);flush()});
 assert.deepEqual(out,[]);
});
test('OP-15 subscribeOn defers connection but does not schedule each notification',()=>{
 const s=new TestScheduler((a,b)=>assert.deepEqual(a,b)),out:unknown[]=[];
 s.run(({flush})=>{defer(()=>{out.push(['connect',s.frame]);return of(1,2)}).pipe(subscribeOn(s,5)).subscribe({next:v=>out.push([v,s.frame]),complete:()=>out.push(['done',s.frame])});assert.deepEqual(out,[]);flush()});
 assert.deepEqual(out,[['connect',5],[1,5],[2,5],['done',5]]);
});
test('OP-15 subscribeOn cancellation before activation prevents connection',()=>{
 const s=new TestScheduler((a,b)=>assert.deepEqual(a,b));let connects=0;
 s.run(({flush})=>{const sub=defer(()=>{connects++;return NEVER}).pipe(subscribeOn(s,5)).subscribe();s.schedule(()=>sub.unsubscribe(),2);flush()});
 assert.equal(connects,0);
});
test('OP-15 subscribeOn misses live preconnection values and tears down active connection',()=>{
 const s=new TestScheduler((a,b)=>assert.deepEqual(a,b)),src=new Subject<number>(),out:number[]=[];let ended=0;
 s.run(({flush})=>{const sub=src.pipe(finalize(()=>ended++),subscribeOn(s,5)).subscribe(v=>out.push(v));s.schedule(()=>src.next(1),1);s.schedule(()=>src.next(2),6);s.schedule(()=>sub.unsubscribe(),7);s.schedule(()=>src.next(3),8);flush()});
 assert.deepEqual(out,[2]);assert.equal(ended,1);
});
test('OP-15 timestamp measures stage-local observation time around observeOn',()=>{
 const s=new TestScheduler((a,b)=>assert.deepEqual(a,b)),before:number[]=[],after:number[]=[];
 s.run(({flush})=>{of(1).pipe(timestamp(s),observeOn(s,5)).subscribe(v=>before.push(v.timestamp));of(1).pipe(observeOn(s,5),timestamp(s)).subscribe(v=>after.push(v.timestamp));flush()});
 assert.deepEqual(before,[0]);assert.deepEqual(after,[5]);
});
test('OP-15 raceWith winner retains entire stream and immediately cancels losers',()=>{
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable,expectSubscriptions})=>{const a=cold('---a---b|'),b=cold('-x---y-|');expectObservable(a.pipe(raceWith(b))).toBe('-x---y-|');expectSubscriptions(a.subscriptions).toBe('^!');expectSubscriptions(b.subscriptions).toBe('^------!')});
});
test('OP-15 raceWith earlier complete or error terminates before successful next',()=>{
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable,expectSubscriptions})=>{const a=cold('---a|'),b=cold('-|');expectObservable(a.pipe(raceWith(b))).toBe('-|');expectSubscriptions(a.subscriptions).toBe('^!');const c=cold('---a|'),d=cold('-#');expectObservable(c.pipe(raceWith(d))).toBe('-#');expectSubscriptions(c.subscriptions).toBe('^!')});
});
test('OP-15 raceWith synchronous first notification prevents later connection; zero extras identity',()=>{
 let connects=0;const other=defer(()=>{connects++;return of(2)}),out:number[]=[];
 of(1,3).pipe(raceWith(other)).subscribe(v=>out.push(v));EMPTY.pipe(raceWith(other)).subscribe();throwError(()=>new Error('early')).pipe(raceWith(other)).subscribe({error:()=>{}});
 assert.deepEqual(out,[1,3]);assert.equal(connects,0);const src=of(1);assert.equal(src.pipe(raceWith()),src);
});
test('OP-15 raceWith silent contenders remain pending and cancellation disconnects both',()=>{
 let ended=0;const a=NEVER.pipe(finalize(()=>ended++)),b=NEVER.pipe(finalize(()=>ended++));const sub=a.pipe(raceWith(b)).subscribe();assert.equal(sub.closed,false);sub.unsubscribe();assert.equal(ended,2);
});


test('OP-16 catchError preserves prefix, releases failed source before fallback and does not catch fallback error',()=>{
 const out:unknown[]=[];let selections=0;
 const src=defer(()=>{out.push('connect');return of(1).pipe(endWith(2),map(x=>{if(x===2)throw 'primary';return x}),finalize(()=>out.push('teardown')));});
 src.pipe(catchError(e=>{selections++;assert.equal(e,'primary');return defer(()=>{out.push('fallback');return throwError(()=> 'secondary')})})).subscribe({next:x=>out.push(x),error:e=>out.push(e)});
 assert.deepEqual(out,['connect',1,'teardown','fallback','secondary']);assert.equal(selections,1);
});
test('OP-16 catchError normal completion does not select fallback; returning caught re-enters recovery',()=>{
 let calls=0,attempts=0;const out:number[]=[];
 of(1).pipe(catchError(()=>{calls++;return of(2)})).subscribe(x=>out.push(x));
 defer(()=>++attempts<3?throwError(()=> 'fail'):of(3)).pipe(catchError((e,caught)=>caught)).subscribe(x=>out.push(x));
 assert.deepEqual(out,[1,3]);assert.equal(calls,0);assert.equal(attempts,3);
});
test('OP-16 retry count is additional subscriptions and emitted prefixes remain',()=>{
 const seen:number[]=[];let attempts=0,err:unknown,finalized=0;
 defer(()=>{const n=++attempts;return of(n,0).pipe(map(v=>{if(v===0)throw n;return v}),finalize(()=>finalized++));}).pipe(retry(2)).subscribe({next:x=>seen.push(x),error:e=>err=e});
 assert.deepEqual(seen,[1,2,3]);assert.equal(attempts,3);assert.equal(finalized,3);assert.equal(err,3);
});
test('OP-16 retry resetOnSuccess resets on next, not completion',()=>{
 let n=0;const out:number[]=[];
 defer(()=>{n++;return n<4?of(n,0).pipe(map(v=>{if(v===0)throw 'fail';return v})):of(4)}).pipe(retry({count:1,resetOnSuccess:true})).subscribe(x=>out.push(x));
 assert.deepEqual(out,[1,2,3,4]);
});
test('OP-16 retry per-error delay first next grants permission and empty completion ends',()=>{
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable,expectSubscriptions})=>{
 const src=cold('-a-#'),control=cold('--x-y|');expectObservable(src.pipe(retry({count:1,delay:()=>control}))).toBe('-a----a-#');
 expectSubscriptions(src.subscriptions).toBe(['^--!','-----^--!']);expectSubscriptions(control.subscriptions).toBe('---^-!');
 const src2=cold('-a-#');expectObservable(src2.pipe(retry({count:2,delay:()=>EMPTY}))).toBe('-a-|');
 });
});
test('OP-16 retry cancellation during waiting prevents subsequent attempt',()=>{
 let n=0;const control=new Subject<void>();let closed=0;const sub=defer(()=>{n++;return throwError(()=> 'fail')}).pipe(retry({count:3,delay:()=>control.pipe(finalize(()=>closed++))})).subscribe();
 sub.unsubscribe();control.next();assert.equal(n,1);assert.equal(closed,1);
});
test('OP-16 repeat counts total executions, zero never connects, errors terminate',()=>{
 let n=0;const src=defer(()=>of(++n));const out:number[]=[];
 src.pipe(repeat(0)).subscribe(x=>out.push(x));assert.equal(n,0);
 src.pipe(repeat(3)).subscribe(x=>out.push(x));assert.deepEqual(out,[1,2,3]);assert.equal(n,3);
 let failures=0;defer(()=>{failures++;return throwError(()=> 'fail')}).pipe(repeat(5)).subscribe({error:e=>assert.equal(e,'fail')});assert.equal(failures,1);
});
test('OP-16 repeat delay is per completion and cancellation detaches permission',()=>{
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable,expectSubscriptions})=>{
 const src=cold('-a|'),control=cold('--x-y|');expectObservable(src.pipe(repeat({count:2,delay:()=>control}))).toBe('-a---a|');
 expectSubscriptions(src.subscriptions).toBe(['^-!','----^-!']);expectSubscriptions(control.subscriptions).toBe('--^-!');
 const src2=cold('-a|');expectObservable(src2.pipe(repeat({count:2,delay:()=>EMPTY}))).toBe('-a|');
 });
});
test('OP-16 resume advances after error and normal completion, including last error',()=>{
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable,expectSubscriptions})=>{
 const a=cold('-a-#'),b=cold('-b|'),c=cold('-c#');expectObservable(a.pipe(onErrorResumeNextWith(b,c))).toBe('-a--b-c|');
 expectSubscriptions(a.subscriptions).toBe('^--!');expectSubscriptions(b.subscriptions).toBe('---^-!');expectSubscriptions(c.subscriptions).toBe('-----^-!');
 });
});
test('OP-16 resume zero extras suppresses source error; invalid input skipped; NEVER blocks',()=>{
 const out:unknown[]=[];throwError(()=> 'fail').pipe(onErrorResumeNextWith()).subscribe({complete:()=>out.push('done')});
 of(1).pipe(onErrorResumeNextWith(null as never,of(2))).subscribe(x=>out.push(x));let connected=0;
 const sub=NEVER.pipe(onErrorResumeNextWith(defer(()=>{connected++;return of(3)}))).subscribe();assert.equal(connected,0);sub.unsubscribe();
 assert.deepEqual(out,['done',1,2]);
 // No assertion of zero later subscription attempts on explicit cancellation: teardown callback can advance a closed output.
});
test('OP-16 retryWhen notifier instantiated once after error, uses persistent error stream',()=>{
 let attempts=0,calls=0;const errors:unknown[]=[],out:number[]=[];
 defer(()=>++attempts<3?throwError(()=>attempts):of(9)).pipe(retryWhen(err$=>{calls++;return err$.pipe(tap(e=>errors.push(e)))})).subscribe(x=>out.push(x));
 assert.equal(calls,1);assert.equal(attempts,3);assert.deepEqual(errors,[1,2]);assert.deepEqual(out,[9]);
});
test('OP-16 retryWhen empty control completes and failed control errors; normal source does not call notifier',()=>{
 let calls=0;const out:unknown[]=[];
 of(1).pipe(retryWhen(()=>{calls++;return EMPTY})).subscribe(x=>out.push(x));assert.equal(calls,0);
 throwError(()=> 'source').pipe(retryWhen(()=>EMPTY)).subscribe({complete:()=>out.push('done')});
 throwError(()=> 'source').pipe(retryWhen(()=>throwError(()=> 'control'))).subscribe({error:e=>out.push(e)});
 assert.deepEqual(out,[1,'done','control']);
});
test('OP-16 retryWhen cancellation disconnects persistent control',()=>{
 const control=new Subject<void>();let attempts=0,closed=0;
 const sub=defer(()=>{attempts++;return throwError(()=> 'fail')}).pipe(retryWhen(()=>control.pipe(finalize(()=>closed++)))).subscribe();
 control.next();assert.equal(attempts,2);sub.unsubscribe();control.next();assert.equal(attempts,2);assert.equal(closed,1);
});

test('OP-16 characterization: resume can attempt later source activation during explicit cancellation',()=>{
 let laterStarts=0;const out:unknown[]=[];
 const sub=NEVER.pipe(onErrorResumeNextWith(defer(()=>{laterStarts++;return of(42)}))).subscribe(x=>out.push(x));
 assert.equal(laterStarts,0);
 sub.unsubscribe();
 assert.equal(laterStarts,1); // 7.8.2 progresses via inner teardown even though output is closed.
 assert.deepEqual(out,[]);
});
test('OP-16 characterization: independent retryWhen permissions can overlap active attempts',()=>{
 const permission=new Subject<void>();let attempts=0,active=0,peak=0;
 const source=defer(()=>{
  if(++attempts===1)return throwError(()=> 'first failure');
  active++;peak=Math.max(peak,active);
  return NEVER.pipe(finalize(()=>active--));
 });
 const sub=source.pipe(retryWhen(()=>permission)).subscribe();
 permission.next();assert.equal(active,1);
 permission.next();assert.equal(active,2);assert.equal(peak,2);assert.equal(attempts,3);
 sub.unsubscribe();assert.equal(active,0);permission.next();assert.equal(attempts,3);
});


test('OP-17 share lazy first activation, live-only delivery and last consumer reset',()=>{
 const producer=new Subject<number>();let starts=0,ends=0;
 const shared=defer(()=>{starts++;return producer.pipe(finalize(()=>ends++))}).pipe(share());
 const a:number[]=[],b:number[]=[],c:number[]=[];assert.equal(starts,0);
 const sa=shared.subscribe(v=>a.push(v));producer.next(1);const sb=shared.subscribe(v=>b.push(v));producer.next(2);
 assert.equal(starts,1);sa.unsubscribe();assert.equal(ends,0);sb.unsubscribe();assert.equal(ends,1);
 const sc=shared.subscribe(v=>c.push(v));producer.next(3);sc.unsubscribe();
 assert.deepEqual([a,b,c],[[1,2],[2],[3]]);assert.equal(starts,2);assert.equal(ends,2);
});
test('OP-17 share default terminal reset versus retained completed connector',()=>{
 let starts=0;const src=defer(()=>of(++starts));const a:number[]=[],b:number[]=[];
 const x=src.pipe(share());x.subscribe(v=>a.push(v));x.subscribe(v=>a.push(v));assert.deepEqual(a,[1,2]);
 const y=src.pipe(share({resetOnComplete:false}));y.subscribe(v=>b.push(v));y.subscribe(v=>b.push(v));assert.deepEqual(b,[3]);assert.equal(starts,3);
});
test('OP-17 share resets after error; retained error is delivered to late subscribers',()=>{
 let starts=0;const src=defer(()=>throwError(()=>++starts));const errs:unknown[]=[];
 const a=src.pipe(share());a.subscribe({error:e=>errs.push(e)});a.subscribe({error:e=>errs.push(e)});
 const b=src.pipe(share({resetOnError:false}));b.subscribe({error:e=>errs.push(e)});b.subscribe({error:e=>errs.push(e)});
 assert.deepEqual(errs,[1,2,3,3]);assert.equal(starts,3);
});
test('OP-17 share delayed zero-consumer reset is cancelled by new consumer; next triggers reset',()=>{
 const permission=new Subject<void>();let starts=0,ends=0;
 const src=defer(()=>{starts++;return NEVER.pipe(finalize(()=>ends++))}).pipe(share({resetOnRefCountZero:()=>permission}));
 const a=src.subscribe();a.unsubscribe();assert.equal(ends,0);
 const b=src.subscribe();permission.next();assert.equal(ends,0);assert.equal(starts,1);
 b.unsubscribe();permission.next();assert.equal(ends,1);const c=src.subscribe();assert.equal(starts,2);c.unsubscribe();permission.next();assert.equal(ends,2);
});
test('OP-17 share empty reset notifier does not reset, custom replay connector retains latest',()=>{
 const src=new Subject<number>();let starts=0,ends=0;
 const x=defer(()=>{starts++;return src.pipe(finalize(()=>ends++))}).pipe(share({connector:()=>new ReplaySubject<number>(1),resetOnRefCountZero:()=>EMPTY}));
 const a=x.subscribe();src.next(1);a.unsubscribe();assert.equal(ends,0);
 const out:number[]=[];const b=x.subscribe(v=>out.push(v));assert.deepEqual(out,[1]);assert.equal(starts,1);b.unsubscribe();src.complete();assert.equal(ends,1);
});
test('OP-17 shareReplay default keeps active producer at zero and replays retained values',()=>{
 const source=new Subject<number>();let starts=0,ends=0;
 const x=defer(()=>{starts++;return source.pipe(finalize(()=>ends++))}).pipe(shareReplay(1));
 const a=x.subscribe();source.next(1);a.unsubscribe();assert.equal(ends,0);source.next(2);
 const out:number[]=[];const b=x.subscribe(v=>out.push(v));source.next(3);assert.deepEqual(out,[2,3]);assert.equal(starts,1);b.unsubscribe();source.complete();assert.equal(ends,1);
});
test('OP-17 shareReplay refCount true resets nonterminal execution at zero',()=>{
 let starts=0,ends=0;const x=defer(()=>{starts++;return NEVER.pipe(startWith(starts),finalize(()=>ends++))}).pipe(shareReplay({bufferSize:1,refCount:true}));
 const out:number[]=[];const a=x.subscribe(v=>out.push(v));a.unsubscribe();const b=x.subscribe(v=>out.push(v));b.unsubscribe();
 assert.deepEqual(out,[1,2]);assert.equal(ends,2);
});
test('OP-17 shareReplay retains completed history even with refCount true and resets errors',()=>{
 let starts=0;const x=defer(()=>of(++starts,10)).pipe(shareReplay({bufferSize:1,refCount:true}));
 const out:unknown[]=[];x.subscribe({next:v=>out.push(v),complete:()=>out.push('done')});x.subscribe({next:v=>out.push(v),complete:()=>out.push('done')});
 assert.deepEqual(out,[1,10,'done',10,'done']);assert.equal(starts,1);
 let fails=0;const y=defer(()=>throwError(()=>++fails)).pipe(shareReplay(1));y.subscribe({error:e=>out.push(e)});y.subscribe({error:e=>out.push(e)});assert.equal(fails,2);assert.deepEqual(out.slice(-2),[1,2]);
});
test('OP-17 shareReplay time window uses clock, trims at expiry and delivers synchronously',()=>{
 const s=new TestScheduler((a,b)=>assert.deepEqual(a,b)),src=new Subject<number>(),out:unknown[]=[];
 s.run(({flush})=>{const x=src.pipe(shareReplay(2,5,s));const first=x.subscribe();s.schedule(()=>src.next(1),1);s.schedule(()=>src.next(2),3);s.schedule(()=>{const late=x.subscribe(v=>out.push([v,s.frame]));assert.deepEqual(out,[[2,6]]);late.unsubscribe();first.unsubscribe();src.complete()},6);flush()});
 assert.deepEqual(out,[[2,6]]);
});
test('OP-17 shareReplay zero buffer is clamped to one',()=>{
 const x=of(1,2).pipe(shareReplay(0));x.subscribe();const late:number[]=[];x.subscribe(v=>late.push(v));assert.deepEqual(late,[2]);
});
test('OP-17 connect wires synchronous branches first; separate outer scopes are independent',()=>{
 let starts=0;const src=defer(()=>{starts++;return of(1,2)});const x=src.pipe(connect(shared=>merge(shared.pipe(map(v=>'a'+v)),shared.pipe(map(v=>'b'+v)))));
 const a:string[]=[],b:string[]=[];x.subscribe(v=>a.push(v));x.subscribe(v=>b.push(v));assert.deepEqual(a,['a1','b1','a2','b2']);assert.deepEqual(b,a);assert.equal(starts,2);
});
test('OP-17 connect selector controls output and owns source cancellation',()=>{
 let starts=0,ends=0;const source=new Subject<number>();
 const x=defer(()=>{starts++;return source.pipe(finalize(()=>ends++))}).pipe(connect(shared=>shared.pipe(map(v=>v*2))));
 const out:number[]=[];const sub=x.subscribe(v=>out.push(v));source.next(2);sub.unsubscribe();source.next(3);assert.deepEqual(out,[4]);assert.equal(starts,1);assert.equal(ends,1);
});
test('OP-17 characterization: connect activates upstream despite synchronous empty selector result',()=>{
 let starts=0,ends=0;const source=defer(()=>{starts++;return NEVER.pipe(finalize(()=>ends++))});let complete=false;
 source.pipe(connect(()=>EMPTY)).subscribe({complete:()=>complete=true});
 assert.equal(complete,true);assert.equal(starts,1);assert.equal(ends,1);
});
test('OP-17 materialize turns next and source terminal into values followed by completion',()=>{
 const a:unknown[]=[],b:unknown[]=[];
 of(1).pipe(materialize()).subscribe({next:n=>a.push([n.kind,n.value]),complete:()=>a.push('done')});
 throwError(()=> 'failure').pipe(materialize()).subscribe({next:n=>b.push([n.kind,n.error]),complete:()=>b.push('done')});
 assert.deepEqual(a,[['N',1],['C',undefined],'done']);assert.deepEqual(b,[['E','failure'],'done']);
});
test('OP-17 materialize cancellation is not encoded completion',()=>{
 const source=new Subject<number>(),out:unknown[]=[];const sub=source.pipe(materialize()).subscribe({next:n=>out.push(n.kind),complete:()=>out.push('done')});source.next(1);sub.unsubscribe();source.complete();assert.deepEqual(out,['N']);
});
test('OP-17 dematerialize decodes plain records and stops at encoded terminal',()=>{
 const out:unknown[]=[];of({kind:'N',value:1} as const,{kind:'C'} as const,{kind:'N',value:2} as const).pipe(dematerialize()).subscribe({next:v=>out.push(v),complete:()=>out.push('done')});
 of({kind:'E',error:'failure'} as const).pipe(dematerialize()).subscribe({error:e=>out.push(e)});
 assert.deepEqual(out,[1,'done','failure']);
});
test('OP-17 materialize and dematerialize round trip values and terminal',()=>{
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable})=>{expectObservable(cold('-a-b-|').pipe(materialize(),dematerialize())).toBe('-a-b-|');expectObservable(cold('-a-b-#').pipe(materialize(),dematerialize())).toBe('-a-b-#')});
});
test('OP-17 characterization: invalid string kind completes, missing kind errors',()=>{
 const out:unknown[]=[];
 of({kind:'unexpected'} as any).pipe(dematerialize()).subscribe({complete:()=>out.push('complete')});
 of({value:1} as any).pipe(dematerialize()).subscribe({error:e=>out.push(e instanceof TypeError)});
 assert.deepEqual(out,['complete',true]);
});


test('OP-18 mapTo emits the captured reference once per source next without flattening',()=>{
 const value={type:'Refresh'};const result=of(1,2).pipe(mapTo(value));const a:unknown[]=[],b:unknown[]=[];
 result.subscribe(x=>a.push(x));result.subscribe(x=>b.push(x));
 assert.deepEqual(a,[value,value]);assert.deepEqual(b,a);assert.ok([...a,...b].every(x=>x===value));
 let starts=0;const inner=defer(()=>{starts++;return of(3)});of(1).pipe(mapTo(inner)).subscribe(x=>assert.equal(x,inner));assert.equal(starts,0);
});
test('OP-18 mapTo preserves next cardinality including undefined, empty and error',()=>{
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable})=>{
 expectObservable(cold('-a-b-|').pipe(mapTo(undefined))).toBe('-x-x-|',{x:undefined});
 expectObservable(cold('--|').pipe(mapTo(5))).toBe('--|');
 expectObservable(cold('-a-#').pipe(mapTo(5))).toBe('-x-#',{x:5});
 });
});
test('OP-18 pluck fixed paths preserve final null and emit undefined for missing intermediate',()=>{
 const xs=[{a:{b:0}},{a:{b:null}},{a:null},{a:{}},null];const out:unknown[]=[],equivalent:unknown[]=[];
 from(xs).pipe(pluck('a','b')).subscribe(v=>out.push(v));
 from(xs).pipe(map(x=>x?.a?.b)).subscribe(v=>equivalent.push(v));
 assert.deepEqual(out,[0,null,undefined,undefined,undefined]);assert.deepEqual(out,equivalent);
});
test('OP-18 pluck rejects empty path at construction and supports symbols and numeric keys',()=>{
 assert.throws(()=>pluck(),/list of properties cannot be empty/);
 const key=Symbol('key'),out:unknown[]=[];
 of({[key]:['v']}).pipe(pluck(key as any,0 as any)).subscribe(v=>out.push(v));
 assert.deepEqual(out,['v']);
});
test('OP-18 pluck follows property access including inherited getters and propagates getter failure',()=>{
 const value=Object.create({get inherited(){return 5}}),bad={get inherited(){throw 'getter-failure'}};const out:unknown[]=[];
 of(value,bad).pipe(pluck('inherited')).subscribe({next:v=>out.push(v),error:e=>out.push(e)});
 assert.deepEqual(out,[5,'getter-failure']);
});
test('OP-18 concatMapTo queues subscriptions to the same cold inner and drains after outer completion',()=>{
 const s=new TestScheduler((a,b)=>assert.deepEqual(a,b));const starts:number[]=[],out:unknown[]=[];
 s.run(({cold,flush})=>{
 const inner=defer(()=>{starts.push(s.frame);return cold('--x---y|')});
 cold('-a--b--c--|').pipe(concatMapTo(inner)).subscribe({next:v=>out.push([s.frame,v]),complete:()=>out.push([s.frame,'done'])});flush();
 });
 assert.deepEqual(starts,[1,8,15]);assert.deepEqual(out,[[3,'x'],[7,'y'],[10,'x'],[14,'y'],[17,'x'],[21,'y'],[22,'done']]);
});
test('OP-18 mergeMapTo default overlap and finite capacity constrain subscription lifetimes',()=>{
 const s=new TestScheduler((a,b)=>assert.deepEqual(a,b));const unlimited:number[]=[],limited:number[]=[];
 s.run(({cold,expectObservable,flush})=>{
 const innerA=defer(()=>{unlimited.push(s.frame);return cold('--x---y|')});
 const innerB=defer(()=>{limited.push(s.frame);return cold('--x---y|')});
 cold('-a--b--c--|').pipe(mergeMapTo(innerA)).subscribe();
 cold('-a--b--c--|').pipe(mergeMapTo(innerB,2)).subscribe();flush();
 });
 assert.deepEqual(unlimited,[1,4,7]);assert.deepEqual(limited,[1,4,8]);
});
test('OP-18 switchMapTo cancels and reconnects even for repeated equal outer values',()=>{
 const s=new TestScheduler((a,b)=>assert.deepEqual(a,b));const starts:number[]=[],ends:number[]=[],out:unknown[]=[];
 s.run(({cold,flush})=>{
 const inner=defer(()=>{starts.push(s.frame);return cold('--x---y|').pipe(finalize(()=>ends.push(s.frame)))});
 cold('-a--a--a--|').pipe(switchMapTo(inner)).subscribe({next:v=>out.push([s.frame,v]),complete:()=>out.push([s.frame,'done'])});flush();
 });
 assert.deepEqual(starts,[1,4,7]);assert.deepEqual(ends,[4,7,14]);assert.deepEqual(out,[[3,'x'],[6,'x'],[9,'x'],[13,'y'],[14,'done']]);
});
test('OP-18 fixed inner forms match parent constant projection values and subscription traces',()=>{
 for(const [special,general] of [[concatMapTo,concatMap],[mergeMapTo,mergeMap],[switchMapTo,switchMap]] as const){
 const s=new TestScheduler((a,b)=>assert.deepEqual(a,b));const a:unknown[]=[],b:unknown[]=[];
 s.run(({cold,flush})=>{
 const innerA=cold('--x-y|'),innerB=cold('--x-y|');
 const outerA=cold('-a-b-c--|'),outerB=cold('-a-b-c--|');
 outerA.pipe(special(innerA)).subscribe({next:v=>a.push([s.frame,v]),complete:()=>a.push([s.frame,'done'])});
 outerB.pipe(general(()=>innerB)).subscribe({next:v=>b.push([s.frame,v]),complete:()=>b.push([s.frame,'done'])});
 flush();assert.deepEqual(innerA.subscriptions,innerB.subscriptions);
 });assert.deepEqual(a,b);
 }
});
test('OP-18 legacy result selectors preserve outer and inner indices with inner-map realization',()=>{
 for(const [special,general] of [[concatMapTo,concatMap],[mergeMapTo,mergeMap],[switchMapTo,switchMap]] as const){
 const input=['x','y'];const selector=(o:string,i:string,oi:number,ii:number)=>[o,i,oi,ii];
 const a:unknown[]=[],b:unknown[]=[];
 of('A','B').pipe(special(input,selector)).subscribe(v=>a.push(v));
 of('A','B').pipe(general((o,oi)=>from(input).pipe(map((i,ii)=>selector(o,i,oi,ii))))).subscribe(v=>b.push(v));
 assert.deepEqual(a,[['A','x',0,0],['A','y',0,1],['B','x',1,0],['B','y',1,1]]);assert.deepEqual(a,b);
 }
});
test('OP-18 bounded queue cancellation discards pending triggers and detaches active inner',()=>{
 let starts=0,ends=0;const inner=defer(()=>{starts++;return NEVER.pipe(finalize(()=>ends++))});
 const sub=of(1,2,3).pipe(concatMapTo(inner)).subscribe();assert.equal(starts,1);sub.unsubscribe();assert.equal(ends,1);assert.equal(starts,1);
});
test('OP-18 fixed live inner reconnects observers rather than restarting producer',()=>{
 const inner=new Subject<number>(),trigger=new Subject<void>(),a:number[]=[],b:number[]=[];
 const ma=trigger.pipe(mergeMapTo(inner)).subscribe(x=>a.push(x));const sw=trigger.pipe(switchMapTo(inner)).subscribe(x=>b.push(x));
 trigger.next();inner.next(1);trigger.next();inner.next(2);
 assert.deepEqual(a,[1,2,2]);assert.deepEqual(b,[1,2]);ma.unsubscribe();sw.unsubscribe();assert.equal(inner.closed,false);assert.equal(inner.observed,false);
});
test('OP-18 pre-created Promise is reused rather than restarted for each trigger',async()=>{
 let executions=0;const fixed=new Promise<number>(resolve=>{executions++;resolve(7)});const out:number[]=[];
 assert.equal(executions,1);
 await new Promise<void>((resolve,reject)=>of(1,2,3).pipe(concatMapTo(fixed)).subscribe({next:v=>out.push(v),error:reject,complete:resolve}));
 assert.deepEqual(out,[7,7,7]);assert.equal(executions,1);
});
test('OP-18 inner error tears down other active subscriptions and pending queue',()=>{
 const outer=new Subject<void>(),inner=new Subject<number>();let teardown=0;const out:unknown[]=[];
 outer.pipe(mergeMapTo(inner.pipe(finalize(()=>teardown++)),2)).subscribe({next:v=>out.push(v),error:e=>out.push(e)});
 outer.next();outer.next();outer.next();inner.next(1);inner.error('fail');assert.deepEqual(out,[1,1,'fail']);assert.equal(teardown,2);assert.equal(outer.observed,false);
});

test('OP-19 aliases are exact function identities at both public entry points',()=>{
 for(const [a,b] of [[combineAll,combineLatestAll],[exhaust,exhaustAll],[flatMap,mergeMap],[legacyOperators.combineAll,combineLatestAll],[legacyOperators.exhaust,exhaustAll],[legacyOperators.flatMap,mergeMap]])assert.equal(a,b);
});
test('OP-19 combineAll waits for outer completion and inner readiness',()=>{
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable,expectSubscriptions})=>{
  const a=cold('-x---y|'),b=cold('--z-|'),outer=cold('-a-b-|',{a,b});
  expectObservable(outer.pipe(combineAll())).toBe('-------u--v|',{u:['x','z'],v:['y','z']});
  expectSubscriptions(a.subscriptions).toBe('-----^-----!');
  expectSubscriptions(b.subscriptions).toBe('-----^---!');
 });
});
test('OP-19 exhaust ignores arrivals while active and drains current inner',()=>{
 new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(({cold,expectObservable,expectSubscriptions})=>{
  const a=cold('--x--|'),b=cold('-y|'),outer=cold('-a-b|',{a,b});
  expectObservable(outer.pipe(exhaust())).toBe('---x--|');
  expectSubscriptions(a.subscriptions).toBe('-^----!');
  expectSubscriptions(b.subscriptions).toBe([]);
 });
});
test('OP-19 flatMap finite concurrency matches mergeMap',()=>{
 const s=new TestScheduler((a,b)=>assert.deepEqual(a,b));
 s.run(({cold,expectObservable})=>{
  const outer=cold('-a-b-|',{a:1,b:2});
  const project=(n:number)=>cold('--x|',{x:n});
  expectObservable(outer.pipe(flatMap(project,1))).toBe('---x--y|',{x:1,y:2});
  expectObservable(outer.pipe(mergeMap(project,1))).toBe('---x--y|',{x:1,y:2});
 });
});
test('OP-19 repeatWhen notifier is lazy and persistent across cycles',()=>{
 const permission=new Subject<void>();let starts=0,calls=0,signals=0;const out:unknown[]=[];
 const source=defer(()=>of(++starts));
 const result=source.pipe(repeatWhen(completions=>{calls++;return merge(completions.pipe(tap(()=>signals++),ignoreElements()),permission)}));
 assert.equal(calls,0);const sub=result.subscribe({next:v=>out.push(v),complete:()=>out.push('done')});
 assert.equal(calls,1);assert.equal(signals,1);permission.next();permission.next();assert.equal(calls,1);assert.equal(signals,3);permission.complete();
 // Completion subject intentionally remains open in merge; explicit cancellation is needed.
 assert.deepEqual(out,[1,2,3]);sub.unsubscribe();assert.equal(permission.observed,false);
});
test('OP-19 repeatWhen control completion waits for active permitted execution',()=>{
 const control=new Subject<void>(),active=new Subject<number>();let starts=0;const out:unknown[]=[];
 defer(()=>++starts===1?of(1):active).pipe(repeatWhen(()=>control)).subscribe({next:v=>out.push(v),complete:()=>out.push('done')});
 control.next();control.complete();assert.deepEqual(out,[1]);active.next(2);active.complete();assert.deepEqual(out,[1,2,'done']);
});
test('OP-19 repeatWhen source error bypasses notifier, notifier error propagates',()=>{
 let calls=0;const out:unknown[]=[];
 throwError(()=> 'source').pipe(repeatWhen(()=>{calls++;return NEVER})).subscribe({error:e=>out.push(e)});
 assert.equal(calls,0);of(1).pipe(repeatWhen(()=>throwError(()=> 'control'))).subscribe({next:v=>out.push(v),error:e=>out.push(e)});
 assert.deepEqual(out,['source',1,'control']);
});
test('OP-19 repeatWhen empty control completes, never control waits, cancellation detaches control',()=>{
 const out:unknown[]=[];of(1).pipe(repeatWhen(()=>EMPTY)).subscribe({next:v=>out.push(v),complete:()=>out.push('done')});assert.deepEqual(out,[1,'done']);
 const control=new Subject<void>();const sub=of(1).pipe(repeatWhen(()=>control)).subscribe();assert.equal(control.observed,true);sub.unsubscribe();assert.equal(control.observed,false);
});
test('OP-19 characterization: persistent unsolicited permissions can overlap, unlike one-shot delay',()=>{
 const c=new Subject<void>();let starts=0,ends=0;
 const s=defer(()=>++starts===1?of(0):NEVER.pipe(finalize(()=>ends++))).pipe(repeatWhen(()=>c)).subscribe();
 c.next();c.next();assert.equal(starts,3);s.unsubscribe();assert.equal(ends,2);
 const d=new Subject<void>();let modern=0;
 const m=defer(()=>++modern===1?of(0):NEVER).pipe(repeat({delay:()=>d})).subscribe();
 d.next();d.next();assert.equal(modern,2);m.unsubscribe();
});
test('OP-19 timeoutWith number switches once and does not monitor replacement',()=>{
 const s=new TestScheduler((a,b)=>assert.deepEqual(a,b));
 s.run(({cold,expectObservable,expectSubscriptions})=>{
  const source=cold('-a-------b|'),fallback=cold('-----x---|');
  expectObservable(source.pipe(timeoutWith(3,fallback,s))).toBe('-a-------x---|');
  expectSubscriptions(source.subscriptions).toBe('^---!');
  expectSubscriptions(fallback.subscriptions).toBe('----^--------!');
 });
});
test('OP-19 timeoutWith Date is first-only and numeric migration matches source and fallback lifetimes',()=>{
 const s=new TestScheduler((a,b)=>assert.deepEqual(a,b));
 s.run(({cold,expectObservable,expectSubscriptions})=>{
  const a=cold('-a--------b|'),b=cold('------a|'),fallback=cold('--x|');
  expectObservable(a.pipe(timeoutWith(new Date(4),fallback,s))).toBe('-a--------b|');
  expectObservable(b.pipe(timeoutWith(new Date(4),fallback,s))).toBe('------x|');
  expectSubscriptions(b.subscriptions).toBe('^---!');
  expectSubscriptions(fallback.subscriptions).toBe('----^--!');
  expectObservable(cold('-a-----b|').pipe(timeoutWith(3,cold('--x|'),s))).toBe('-a----x|');
  expectObservable(cold('-a-----b|').pipe(timeout({each:3,with:()=>cold('--x|'),scheduler:s}))).toBe('-a----x|');
 });
});
test('OP-19 timeoutWith forwards early terminal and cancels without starting fallback',()=>{
 const s=new TestScheduler((a,b)=>assert.deepEqual(a,b));let starts=0;
 s.run(({cold,expectObservable})=>{
  const fallback=defer(()=>{starts++;return of('x')});
  expectObservable(cold('-a|').pipe(timeoutWith(5,fallback,s))).toBe('-a|');
  expectObservable(cold('-a#').pipe(timeoutWith(5,fallback,s))).toBe('-a#');
  expectObservable(cold('-------a|').pipe(timeoutWith(5,fallback,s)),'---!').toBe('---');
 });
 assert.equal(starts,0);
});
test('OP-19 timeoutWith tears down primary before replacement activation',()=>{
 const s=new TestScheduler((a,b)=>assert.deepEqual(a,b));const order:string[]=[];
 s.run(({flush})=>{
  NEVER.pipe(finalize(()=>order.push('primary closed')),timeoutWith(2,defer(()=>{order.push('fallback connected');return of(1)}),s)).subscribe();
  flush();
 });
 assert.deepEqual(order,['primary closed','fallback connected']);
});

import type { ConnectableObservable } from 'rxjs';

test('OP-20 publish separates observation, activation and individual teardown',()=>{
 let starts=0,ends=0;
 const input=new Subject<number>();
 const shared=defer(()=>{starts++;return input.pipe(finalize(()=>ends++))}).pipe(publish());
 const a:number[]=[],b:number[]=[];
 const sa=shared.subscribe(x=>a.push(x)),sb=shared.subscribe(x=>b.push(x));
 assert.equal(starts,0);
 const connection=shared.connect();assert.equal(shared.connect(),connection);assert.equal(starts,1);
 input.next(1);sa.unsubscribe();input.next(2);sb.unsubscribe();assert.equal(ends,0);
 connection.unsubscribe();assert.equal(ends,1);assert.deepEqual(a,[1]);assert.deepEqual(b,[1,2]);
});

test('OP-20 publish synchronous source reaches both preattached observers',()=>{
 let starts=0;const shared=defer(()=>{starts++;return of(1,2)}).pipe(publish());
 const a:unknown[]=[],b:unknown[]=[],late:unknown[]=[];
 shared.subscribe({next:x=>a.push(x),complete:()=>a.push('done')});
 shared.subscribe({next:x=>b.push(x),complete:()=>b.push('done')});
 assert.equal(starts,0);shared.connect();assert.equal(starts,1);
 shared.subscribe({next:x=>late.push(x),complete:()=>late.push('done')});
 assert.deepEqual(a,[1,2,'done']);assert.deepEqual(b,a);assert.deepEqual(late,['done']);
 shared.connect();assert.equal(starts,2);assert.deepEqual(late,['done']);
});

test('OP-20 multicast fresh factory resets generation, fixed instance retains it',()=>{
 for(const fresh of [false,true]){
  let starts=0,creates=0;const fixed=new Subject<number>();
  const shared=defer(()=>of(++starts)).pipe(multicast(fresh?()=>{creates++;return new Subject<number>()}:()=>fixed));
  const a:unknown[]=[],b:unknown[]=[];
  shared.subscribe({next:x=>a.push(x),complete:()=>a.push('done')});shared.connect();
  shared.subscribe({next:x=>b.push(x),complete:()=>b.push('done')});shared.connect();
  assert.deepEqual(a,[1,'done']);assert.deepEqual(b,fresh?[2,'done']:['done']);assert.equal(starts,2);assert.equal(creates,fresh?2:0);
 }
});

test('OP-20 disconnect does not complete observers; factory generation does not migrate them',()=>{
 for(const fresh of [false,true]){
  const input=new Subject<number>(),fixed=new Subject<number>();
  const shared=input.pipe(multicast(()=>fresh?new Subject<number>():fixed));
  const a:unknown[]=[],b:unknown[]=[];
  const sa=shared.subscribe({next:x=>a.push(x),complete:()=>a.push('done')});
  const c=shared.connect();input.next(1);c.unsubscribe();assert.equal(sa.closed,false);
  const sb=shared.subscribe(x=>b.push(x));const d=shared.connect();input.next(2);
  assert.deepEqual(a,fresh?[1]:[1,2]);assert.deepEqual(b,[2]);sa.unsubscribe();sb.unsubscribe();d.unsubscribe();
 }
});

test('OP-20 publishBehavior seed, current state, terminal exclusion',()=>{
 const input=new Subject<number>(),shared=input.pipe(publishBehavior(0));
 const a:unknown[]=[],b:unknown[]=[],late:unknown[]=[];
 shared.subscribe({next:x=>a.push(x),complete:()=>a.push('done')});assert.deepEqual(a,[0]);
 shared.connect();input.next(1);
 shared.subscribe({next:x=>b.push(x),complete:()=>b.push('done')});input.next(2);input.complete();
 shared.subscribe({next:x=>late.push(x),complete:()=>late.push('done')});
 assert.deepEqual(a,[0,1,2,'done']);assert.deepEqual(b,[1,2,'done']);assert.deepEqual(late,['done']);
});

test('OP-20 publishLast releases only final successful value and caches it',()=>{
 const input=new Subject<number>(),shared=input.pipe(publishLast());const a:unknown[]=[],b:unknown[]=[];
 shared.subscribe({next:x=>a.push(x),complete:()=>a.push('done')});shared.connect();input.next(1);input.next(2);assert.deepEqual(a,[]);
 input.complete();shared.subscribe({next:x=>b.push(x),complete:()=>b.push('done')});
 assert.deepEqual(a,[2,'done']);assert.deepEqual(b,a);
});

test('OP-20 publishLast empty/error and disconnection do not release values',()=>{
 const empty=EMPTY.pipe(publishLast());const a:unknown[]=[];empty.subscribe({next:x=>a.push(x),complete:()=>a.push('done')});empty.connect();assert.deepEqual(a,['done']);
 const input=new Subject<number>(),shared=input.pipe(publishLast());const b:unknown[]=[];
 const sub=shared.subscribe({next:x=>b.push(x),error:e=>b.push(e)});const c=shared.connect();input.next(1);c.unsubscribe();assert.deepEqual(b,[]);
 shared.connect();input.error('err');assert.deepEqual(b,['err']);assert.equal(sub.closed,true);
});

test('OP-20 publishLast fixed connector retains pending value across disconnect and empty reconnect',()=>{
 let starts=0;const input=new Subject<number>();
 const shared=defer(()=>++starts===1?input:EMPTY).pipe(publishLast());const a:unknown[]=[];
 shared.subscribe({next:x=>a.push(x),complete:()=>a.push('done')});const c=shared.connect();input.next(7);c.unsubscribe();assert.deepEqual(a,[]);
 shared.connect();assert.deepEqual(a,[7,'done']);
});

test('OP-20 publishReplay count and retained error',()=>{
 const input=new Subject<number>(),shared=input.pipe(publishReplay(2)) as ConnectableObservable<number>;
 const a:unknown[]=[],b:unknown[]=[];shared.connect();input.next(1);input.next(2);input.next(3);
 shared.subscribe({next:x=>a.push(x),error:e=>a.push(e)});input.error('err');
 shared.subscribe({next:x=>b.push(x),error:e=>b.push(e)});
 assert.deepEqual(a,[2,3,'err']);assert.deepEqual(b,a);
});

test('OP-20 publishReplay timestamp provider trims at age boundary without scheduling',()=>{
 let now=0;const input=new Subject<number>(),shared=input.pipe(publishReplay(3,10,{now:()=>now})) as ConnectableObservable<number>;
 shared.connect();input.next(1);now=5;input.next(2);now=10;const a:number[]=[];const s=shared.subscribe(x=>a.push(x));
 assert.deepEqual(a,[2]);s.unsubscribe();input.complete();
});

test('OP-20 publish selector attaches both branches before activation and uses fresh connectors',()=>{
 let starts=0;const shared=defer(()=>of(++starts)).pipe(publish(s=>merge(s,s)));
 const a:number[]=[],b:number[]=[];shared.subscribe(x=>a.push(x));shared.subscribe(x=>b.push(x));
 assert.deepEqual(a,[1,1]);assert.deepEqual(b,[2,2]);assert.equal(starts,2);
});

test('OP-20 characterization: publishReplay selector captures fixed connector, unlike fresh connect',()=>{
 let starts=0;const source=defer(()=>of(++starts));
 const legacy=source.pipe(publishReplay(1,Infinity,s=>s));
 const a:number[]=[],b:number[]=[];legacy.subscribe(x=>a.push(x));legacy.subscribe(x=>b.push(x));
 assert.deepEqual(a,[1]);assert.deepEqual(b,[1]);assert.equal(starts,2);
 const fresh=source.pipe(connect(s=>s,{connector:()=>new ReplaySubject<number>(1)}));
 const c:number[]=[],d:number[]=[];fresh.subscribe(x=>c.push(x));fresh.subscribe(x=>d.push(x));
 assert.deepEqual(c,[3]);assert.deepEqual(d,[4]);
});

test('OP-21 all five default variadic pipeable combinations agree with With forms',()=>{
 const pairs=[[legacyOperators.combineLatest,combineLatestWith],[legacyOperators.concat,concatWith],[legacyOperators.merge,mergeWith],[legacyOperators.race,raceWith],[legacyOperators.zip,zipWith]] as const;
 for(const [legacy,modern] of pairs){
  const a:unknown[]=[],b:unknown[]=[]; const input=of(10,20);
  of(1,2).pipe(legacy(input) as any).subscribe({next:v=>a.push(v),complete:()=>a.push('done')});
  of(1,2).pipe(modern(input) as any).subscribe({next:v=>b.push(v),complete:()=>b.push('done')});
  assert.deepEqual(a,b);
 }
});
test('OP-21 combineLatest normalizes auxiliary list and spreads selector arguments',()=>{
 const out:number[]=[];
 of(1,2).pipe(legacyOperators.combineLatest([of(10),of(100)],(a,b,c)=>a+b+c)).subscribe(v=>out.push(v));
 assert.deepEqual(out,[112]);
});
test('OP-21 combineLatest selector may emit an Observable as ordinary data',()=>{
 const value=of(7),out:unknown[]=[];
 of(1).pipe(legacyOperators.combineLatest(of(2),()=>value)).subscribe(v=>out.push(v));
 assert.equal(out[0],value);assert.equal(out.length,1);
});
test('OP-21 concat optional scheduler defers description admission',()=>{
 const scheduler=new TestScheduler((a,b)=>assert.deepEqual(a,b));const out:unknown[]=[];let starts=0;
 defer(()=>{starts++;return of(1)}).pipe(legacyOperators.concat(of(2),scheduler)).subscribe({next:v=>out.push(v),complete:()=>out.push('done')});
 assert.equal(starts,0);assert.deepEqual(out,[]);scheduler.flush();assert.equal(starts,1);assert.deepEqual(out,[1,2,'done']);
});
test('OP-21 concat cancellation before scheduled admission prevents connection',()=>{
 const scheduler=new TestScheduler((a,b)=>assert.deepEqual(a,b));let starts=0;
 const s=defer(()=>{starts++;return NEVER}).pipe(legacyOperators.concat(of(2),scheduler)).subscribe();
 s.unsubscribe();scheduler.flush();assert.equal(starts,0);
});
test('OP-21 merge capacity queues input descriptions FIFO and drains on completion',()=>{
 const a=new Subject<number>(),b=new Subject<number>(),c=new Subject<number>();const out:unknown[]=[];const starts:string[]=[];
 const wrap=(name:string,s:Subject<number>)=>defer(()=>{starts.push(name);return s});
 wrap('a',a).pipe(legacyOperators.merge(wrap('b',b),wrap('c',c),2)).subscribe({next:v=>out.push(v),complete:()=>out.push('done')});
 assert.deepEqual(starts,['a','b']);c.next(99);a.next(1);b.next(2);a.complete();assert.deepEqual(starts,['a','b','c']);c.next(3);b.complete();c.complete();assert.deepEqual(out,[1,2,3,'done']);
});
test('OP-21 merge scheduler and capacity are independent controls',()=>{
 const scheduler=new TestScheduler((a,b)=>assert.deepEqual(a,b));const a=new Subject<number>(),b=new Subject<number>();const starts:string[]=[];
 const s=defer(()=>{starts.push('a');return a}).pipe(legacyOperators.merge(defer(()=>{starts.push('b');return b}),1,scheduler)).subscribe();
 assert.deepEqual(starts,[]);scheduler.flush();assert.deepEqual(starts,['a']);a.complete();assert.deepEqual(starts,['a','b']);s.unsubscribe();assert.equal(b.observed,false);
});
test('OP-21 merge cancellation discards pending connections',()=>{
 let starts=0;const primary=new Subject<number>();const s=primary.pipe(legacyOperators.merge(defer(()=>{starts++;return of(2)}),1)).subscribe();
 assert.equal(primary.observed,true);s.unsubscribe();assert.equal(primary.observed,false);assert.equal(starts,0);
});
test('OP-21 race normalizes list while raceWith observes array entries as values',()=>{
 const a=of(10),b=of(20),legacy:unknown[]=[],modern:unknown[]=[];
 NEVER.pipe(legacyOperators.race([a,b])).subscribe(v=>legacy.push(v));
 NEVER.pipe(raceWith([a,b])).subscribe(v=>modern.push(v));
 assert.deepEqual(legacy,[10]);assert.deepEqual(modern,[a,b]);
});
test('OP-21 race empty auxiliary list is identity; empty primary prevents later activation',()=>{
 const source=of(1);assert.equal(source.pipe(legacyOperators.race([])),source);
 let starts=0;EMPTY.pipe(legacyOperators.race([defer(()=>{starts++;return of(2)})])).subscribe();assert.equal(starts,0);
});
test('OP-21 zip selector is positional and may change output type',()=>{
 const out:unknown[]=[];
 of(1,2).pipe(legacyOperators.zip(of(10,20),(a,b)=>String(a+b))).subscribe(v=>out.push(v));assert.deepEqual(out,['11','22']);
});
test('OP-21 characterization: declared zip auxiliary array is treated as one source of Observable objects',()=>{
 const a=of(10),b=of(20),out:unknown[]=[],spread:unknown[]=[];
 of(1,2).pipe(legacyOperators.zip([a,b])).subscribe(v=>out.push(v));
 of(1,2).pipe(legacyOperators.zip(a,b)).subscribe(v=>spread.push(v));
 assert.deepEqual(out,[[1,a],[2,b]]);assert.deepEqual(spread,[[1,10,20]]);
});
test('OP-21 zip selector error tears down connected sources',()=>{
 const a=new Subject<number>(),b=new Subject<number>();const errors:unknown[]=[];
 a.pipe(legacyOperators.zip(b,()=>{throw 'selector'})).subscribe({error:e=>errors.push(e)});
 a.next(1);b.next(2);assert.deepEqual(errors,['selector']);assert.equal(a.observed,false);assert.equal(b.observed,false);
});

test('OP-22 refCount one active connection and last-release teardown',()=>{
 const input=new Subject<number>();let starts=0,stops=0;
 const shared=defer(()=>{starts++;return input.pipe(finalize(()=>stops++))}).pipe(publish(),legacyOperators.refCount());
 const a:number[]=[],b:number[]=[];assert.equal(starts,0);
 const sa=shared.subscribe(v=>a.push(v));input.next(1);const sb=shared.subscribe(v=>b.push(v));input.next(2);sa.unsubscribe();assert.equal(stops,0);input.next(3);sb.unsubscribe();assert.equal(starts,1);assert.equal(stops,1);assert.deepEqual(a,[1,2]);assert.deepEqual(b,[2,3]);const sc=shared.subscribe();assert.equal(starts,2);sc.unsubscribe();assert.equal(stops,2);
});
test('OP-22 characterization: refCount synchronous initial activation continues upstream after downstream take',()=>{
 const seen:number[]=[],out:number[]=[];of(1,2,3).pipe(tap(v=>seen.push(v)),publish(),legacyOperators.refCount(),take(1)).subscribe(v=>out.push(v));assert.deepEqual(out,[1]);assert.deepEqual(seen,[1,2,3]);
});
test('OP-22 fixed versus factory connector terminal retention',()=>{
 let fs=0,ns=0;const fixed=defer(()=>of(++fs)).pipe(publish(),legacyOperators.refCount());const a:number[]=[],b:number[]=[];fixed.subscribe(v=>a.push(v));fixed.subscribe(v=>b.push(v));assert.deepEqual(a,[1]);assert.deepEqual(b,[]);assert.equal(fs,1);
 const fresh=defer(()=>of(++ns)).pipe(multicast(()=>new Subject<number>()),legacyOperators.refCount());const c:number[]=[],d:number[]=[];fresh.subscribe(v=>c.push(v));fresh.subscribe(v=>d.push(v));assert.deepEqual(c,[1]);assert.deepEqual(d,[2]);
});
test('OP-22 exact pipeable recovery alias and zero-extra error suppression',()=>{
 assert.equal(legacyOperators.onErrorResumeNext,onErrorResumeNextWith);const out:unknown[]=[];throwError(()=>Error('ignored')).pipe(legacyOperators.onErrorResumeNext()).subscribe({next:v=>out.push(v),error:e=>out.push(e),complete:()=>out.push('done')});assert.deepEqual(out,['done']);
});
test('OP-22 partition independent lazy branches',()=>{
 let starts=0;const calls:number[][]=[];const [yes,no]=defer(()=>{starts++;return of(1,2,3,4)}).pipe(legacyOperators.partition((v,i)=>{calls.push([v,i]);return v%2===0}));assert.equal(starts,0);const a:number[]=[],b:number[]=[];yes.subscribe(v=>a.push(v));no.subscribe(v=>b.push(v));assert.equal(starts,2);assert.deepEqual(a,[2,4]);assert.deepEqual(b,[1,3]);assert.deepEqual(calls,[[1,0],[2,1],[3,2],[4,3],[1,0],[2,1],[3,2],[4,3]]);
});
test('OP-22 partition distinct observation indexes can defeat complementarity',()=>{
 const input=new Subject<number>();const [yes,no]=input.pipe(legacyOperators.partition((_v,i)=>i%2===0));const a:number[]=[],b:number[]=[];const sa=yes.subscribe(v=>a.push(v));input.next(1);const sb=no.subscribe(v=>b.push(v));input.next(2);input.next(3);sa.unsubscribe();input.next(4);sb.unsubscribe();assert.deepEqual(a,[1,3]);assert.deepEqual(b,[3]);assert.equal(input.observed,false);
});
test('OP-22 partition predicate error is branch-local',()=>{
 const input=new Subject<number>();let calls=0;const [yes,no]=input.pipe(legacyOperators.partition(()=>{if(++calls===1)throw 'first';return false}));const a:unknown[]=[],b:number[]=[];yes.subscribe({error:e=>a.push(e)});const s=no.subscribe(v=>b.push(v));input.next(7);assert.deepEqual(a,['first']);assert.deepEqual(b,[7]);assert.equal(input.observed,true);s.unsubscribe();assert.equal(input.observed,false);
});
test('OP-22 empty folds and scan-last discrepancy',()=>{
 const collect=(o:any)=>{const a:unknown[]=[];o.subscribe({next:(v:unknown)=>a.push(v),error:(e:unknown)=>a.push(e instanceof EmptyError?'EmptyError':e),complete:()=>a.push('done')});return a};
 const add=(a:number,b:number)=>a+b;assert.deepEqual(collect(EMPTY.pipe(scan(add,0))),['done']);assert.deepEqual(collect(EMPTY.pipe(scan(add))),['done']);assert.deepEqual(collect(EMPTY.pipe(reduce(add,0))),[0,'done']);assert.deepEqual(collect(EMPTY.pipe(reduce(add))),['done']);assert.deepEqual(collect(EMPTY.pipe(reduce((_a:undefined,_b:never)=>undefined,undefined))),[undefined,'done']);assert.deepEqual(collect(EMPTY.pipe(scan(add,0),last())),['EmptyError']);
});
test('OP-22 seed presence and source indices',()=>{
 for(const f of [scan,reduce]){const fold:any=f;const indices:number[]=[];of(2,3,4).pipe(fold((a:number,b:number,i:number)=>{indices.push(i);return a+b})).subscribe();assert.deepEqual(indices,[1,2]);const args:unknown[][]=[];of(2,3).pipe(fold((a:number|undefined,b:number,i:number)=>{args.push([a,b,i]);return (a??0)+b},undefined)).subscribe();assert.deepEqual(args,[[undefined,2,0],[2,3,1]]);}
});
test('OP-22 fold slots independent but seed reference not cloned',()=>{
 const state={n:0};const mutable=of(1).pipe(scan((s,v)=>{s.n+=v;return s},state));const a:number[]=[];mutable.subscribe(v=>a.push(v.n));mutable.subscribe(v=>a.push(v.n));assert.deepEqual(a,[1,2]);const pure=of(1,2).pipe(scan((s,v)=>s+v,0));const b:number[]=[],c:number[]=[];pure.subscribe(v=>b.push(v));pure.subscribe(v=>c.push(v));assert.deepEqual(b,[1,3]);assert.deepEqual(c,b);
});
test('OP-22 reduce cancellation and failure do not release partial state',()=>{
 const src=new Subject<number>();const a:unknown[]=[];const s=src.pipe(reduce((x,y)=>x+y,0)).subscribe({next:v=>a.push(v),complete:()=>a.push('done')});src.next(4);s.unsubscribe();src.complete();assert.deepEqual(a,[]);const errors:unknown[]=[];of(1,2).pipe(reduce((x,y)=>{if(y===2)throw 'fold';return x+y},0)).subscribe({next:v=>errors.push(v),error:e=>errors.push(e)});assert.deepEqual(errors,['fold']);
});

test('refCount counts across outputs of one connectable while separate share compositions own separate connections', () => {
  const run = (strategy: 'refCount' | 'share') => {
    let starts = 0
    let stops = 0
    const source = defer(() => {
      starts++
      return NEVER.pipe(finalize(() => { stops++ }))
    })
    const connectable = source.pipe(publish())
    const compose = () => strategy === 'refCount'
      ? connectable.pipe(legacyOperators.refCount())
      : source.pipe(share())

    const a = compose().subscribe()
    const b = compose().subscribe()
    const afterBoth = { starts, stops }
    a.unsubscribe()
    const afterFirstRelease = { starts, stops }
    b.unsubscribe()
    return [afterBoth, afterFirstRelease, { starts, stops }]
  }

  assert.deepEqual(run('refCount'), [
    { starts: 1, stops: 0 }, { starts: 1, stops: 0 }, { starts: 1, stops: 1 }
  ])
  assert.deepEqual(run('share'), [
    { starts: 2, stops: 0 }, { starts: 2, stops: 1 }, { starts: 2, stops: 2 }
  ])
})

test('switchMap characterization when projecting A synchronously feeds B back to the outer source', () => {
  const outer = new Subject<'A' | 'B'>()
  const branches = { A: new Subject<string>(), B: new Subject<string>() }
  const events: string[] = []
  const releases: string[] = []
  const result = outer.pipe(
    switchMap(key => {
      if (key === 'A') outer.next('B')
      return defer(() => {
        events.push('connect ' + key)
        return branches[key].pipe(finalize(() => releases.push(key)))
      })
    })
  ).subscribe({
    next: value => events.push(value),
    complete: () => events.push('complete')
  })

  outer.next('A')
  branches.A.next('A1')
  branches.B.next('B1')
  outer.complete()
  assert.equal(result.closed, false)
  assert.deepEqual(releases, [])
  branches.B.complete()
  branches.A.next('A2')
  assert.equal(result.closed, true)
  assert.deepEqual(events, ['connect B', 'connect A', 'A1', 'B1', 'complete'])
  assert.deepEqual(releases.sort(), ['A', 'B'])
})

test('take characterization when value N synchronously triggers a source error before completion', () => {
  const source = new Subject<string>()
  const failure = new Error('source failed during delivery')
  const events: unknown[] = []
  const result = source.pipe(
    finalize(() => events.push('release source')),
    take(1)
  ).subscribe({
    next: value => {
      events.push(value)
      source.error(failure)
    },
    error: error => events.push(error),
    complete: () => events.push('complete')
  })

  source.next('A')
  assert.deepEqual(events, ['A', failure, 'release source'])
  assert.equal(result.closed, true)
})

test('throttle characterization with synchronous trailing releases and nested control subscriptions', () => {
  const selected: string[] = []
  const events: string[] = []
  const active: number[] = []
  let controls = 0
  const trackOpenControl = defer(() => {
    active.push(++controls)
    return NEVER.pipe(finalize(() => { active.push(--controls) }))
  })

  const result = of('A', 'B').pipe(
    throttle(value => {
      selected.push(value)
      return selected.length % 2 === 1 ? of(0) : trackOpenControl
    }, { leading: false, trailing: true })
  ).subscribe({
    next: value => events.push(value),
    complete: () => events.push('complete')
  })

  assert.deepEqual(selected, ['A', 'A', 'B', 'B'])
  assert.deepEqual(events, ['A', 'B', 'complete'])
  assert.deepEqual(active, [1, 2, 1, 0])
  assert.equal(result.closed, true)
})

test('sample characterization after synchronous data completion still sets up and releases the notifier', () => {
  const events: string[] = []
  const notifier = new Observable<void>(subscriber => {
    events.push('connect closed=' + subscriber.closed)
    subscriber.next()
    return () => events.push('release notifier')
  })
  const result = of(1, 2).pipe(sample(notifier)).subscribe({
    next: value => events.push('unexpected ' + value),
    complete: () => events.push('complete')
  })
  assert.deepEqual(events, ['complete', 'connect closed=true', 'release notifier'])
  assert.equal(result.closed, true)
})

test('sequenceEqual still attempts a comparison connection after a synchronous source error', () => {
  const events: unknown[] = []
  const failure = new Error('source failed')
  const comparison$ = new Observable<number>(subscriber => {
    events.push(['connect', subscriber.closed])
    return () => events.push('teardown')
  })
  throwError(() => failure).pipe(sequenceEqual(comparison$)).subscribe({
    next: value => events.push(value),
    error: error => events.push(error),
    complete: () => events.push('complete')
  })
  assert.deepEqual(events, [failure, ['connect', true], 'teardown'])
})
