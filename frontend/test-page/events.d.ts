/**
 * The `events` package ships no types, and the drawing library's own types name it. Nothing here
 * listens through it, so the class is declared empty.
 */
declare module 'events' {
  export class EventEmitter {}
}
