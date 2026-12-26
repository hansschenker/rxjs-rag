import type { Observable } from 'rxjs'

export const complete = Symbol('complete')

export function trace(source$: Observable<unknown>) {
  const events: unknown[] = []
  const connection = source$.subscribe({
    next: value => events.push(value),
    error: error => events.push(error),
    complete: () => events.push(complete)
  })
  return { events, connection }
}
