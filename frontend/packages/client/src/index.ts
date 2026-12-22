import { encodeQueryHandle } from '@grax/wire';

export function newQueryHandle(): string {
  return encodeQueryHandle(crypto.getRandomValues(new Uint8Array(16)));
}
