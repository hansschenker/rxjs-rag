import { test } from 'node:test';
import assert from 'node:assert/strict';
import { EMPTY, NEVER, of, throwError, map, filter, tap, ignoreElements, finalize, scan, reduce, mergeMap, switchMap, concatMap, exhaustMap } from 'rxjs';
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
