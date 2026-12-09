import { test } from 'node:test';
import assert from 'node:assert/strict';
import { EMPTY, of, scan, reduce, mergeMap, switchMap, concatMap, exhaustMap } from 'rxjs';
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
