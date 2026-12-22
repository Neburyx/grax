import { expect } from 'vitest';
import { decodeResponse, WireError, type WireErrorKind } from '../src/index.ts';

export type Change = Record<string, string | undefined>;

/** An object from the written text of each member; `undefined` leaves a member out. */
export const object = (members: Change) =>
  `{${Object.entries(members)
    .flatMap(([name, value]) => (value === undefined ? [] : [`"${name}":${value}`]))
    .join(',')}}`;

export const response = (body: string, change: Change = {}) =>
  object({ format_version: '2', body, ...change });

export const refuses = (text: string, kind: WireErrorKind) =>
  expect(() => decodeResponse(text)).toThrow(new WireError(kind));

export const U64 = '18446744073709551615';
export const OVER_U64 = '18446744073709551616';
