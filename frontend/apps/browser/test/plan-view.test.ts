import { decodeResponse, type Plan } from '@grax/wire';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it } from 'vitest';
import { PlanView, widths } from '../src/views/plan-view.tsx';

interface Node {
  id: number;
  name: string;
  args: { name: string; value: string }[];
  children: Node[];
  profile?: { rows: string; work: string; time_coarse: string };
}

const step = (name: string, children: Node[] = [], args = 0): Node => ({
  id: 7,
  name,
  args: Array.from({ length: args }, (_, at) => ({ name: `a${at}`, value: `v${at};` })),
  children,
});

/** The page's plan of these segments, from the text of a response. */
function plan(segments: Node[]): Plan {
  // `rows` and `work` are numbers in the text, of more digits than a `Number` holds.
  const text = JSON.stringify({
    format_version: 3,
    handle: 'AAAAAAAAAAAAAAAAAAAAAA',
    effective_deadline: null,
    body: { kind: 'plan', plan: { segments } },
  }).replace(/"(rows|work)":"(\d+)"/g, '"$1":$2');
  const { body } = decodeResponse(text);
  if (body.kind !== 'plan') throw new Error(body.kind);
  return body.plan;
}

const drawn = (...segments: Node[]) =>
  renderToStaticMarkup(createElement(PlanView, { id: 4, plan: plan(segments) }));
const found = (html: string, what: RegExp) => [...html.matchAll(what)].map(([, one]) => one);
const names = (html: string) => found(html, /<b><bdi>([^<]*)<\/bdi>/g);
/** The text of the page as it is read, with nothing between elements. */
const read = (html: string) => html.replace(/<[^>]*>/g, '');

describe('a drawn plan', () => {
  it('has each step inside the step it feeds, in order, though all have one id', () => {
    const html = drawn(step('A', [step('B', [step('C')]), step('D')]), step('E'));
    // The lists opened and closed around the names.
    const shape = found(html, /(<ul|<\/ul>|<b><bdi>[^<]*)/g).map((one) =>
      one === '<ul' ? '(' : one === '</ul>' ? ')' : one?.slice('<b><bdi>'.length),
    );
    expect(shape.join('')).toBe('(A(B(C)D)E)');
  });

  it('has the figures of a profiled step, each named and to its last digit', () => {
    const profile = {
      rows: '18446744073709551615',
      work: '9007199254740993',
      time_coarse: '340282366920938463463374607431768211455',
    };
    const html = drawn({ ...step('A'), profile });
    expect(read(html)).toContain(
      'Rows 18446744073709551615 Work 9007199254740993 Time 340282366920938463463374607431.768211455 s',
    );
    expect(html).toContain('Time includes the steps below it');
  });

  it('has no figure and no column for an explained plan', () => {
    const html = drawn(step('A', [], 1));
    expect(read(html)).toContain('a0=v0;');
    expect(html).not.toMatch(/Rows|Work|Time|figure/);
    expect(html).toContain('without running the statement');
  });

  it('is a region named for its result', () => {
    expect(drawn(step('A'))).toMatch(/^<section [^>]*aria-label="Plan of result 4"/);
  });

  it('says that a plan has no steps', () => {
    expect(drawn()).toContain('The plan has no steps.');
  });

  it('shows names and arguments as text, their controls as escapes, and no more than so much', () => {
    const hostile = '<img src=x>\u202e';
    const html = drawn({ ...step(hostile), args: [{ name: hostile, value: hostile }] });
    expect(html).not.toContain('<img');
    expect(html).not.toContain('\u202e');
    expect(found(html, /(\\u202E)/g)).toHaveLength(3);
    const long = drawn({
      ...step('n'.repeat(201)),
      args: [{ name: 'k'.repeat(102), value: 'v'.repeat(1_003) }],
    });
    expect(long).toContain(`<bdi>${'n'.repeat(200)}</bdi>`);
    expect(long).toContain(`<bdi>${'k'.repeat(100)}</bdi>`);
    expect(long).toContain(`<bdi>${'v'.repeat(1_000)}</bdi>`);
    expect(found(long, /… (\d) more/g)).toEqual(['1', '2', '3']);
  });

  it('has columns as wide as their longest figure, at any depth, and no narrower than a name', () => {
    const at = (rows: string, work: string, time: string, children: Step[] = []): Step => ({
      profile: { rows, work, time },
      children,
    });
    type Step = Parameters<typeof widths>[0][number];
    expect(widths([at('1', '2', '3 s')])).toEqual([4, 4, 4]);
    const deep = at('1', '2', '3 ns', [
      at('18446744073709551615', '1', '1 ns'),
      at('1', '9007199254740993', '18446744073.709551617 s'),
    ]);
    expect(widths([deep, at('12345', '1', '1 ns')])).toEqual([20, 16, 23]);
  });

  const chain = (length: number) =>
    Array.from({ length }, (_, at) => length - 1 - at).reduce<Node[]>(
      (below, at) => [step(`s${at}`, below)],
      [],
    );

  it('draws 200 steps of all segments, the first of the tree, and counts the rest', () => {
    const wide = (length: number) => Array.from({ length }, (_, at) => step(`w${at}`));
    const whole = drawn(step('A', wide(198)), step('B'));
    expect(names(whole)).toHaveLength(200);
    expect(whole).not.toContain('not drawn');
    const one = drawn(step('A', wide(198)), step('B', [step('C')]));
    expect(names(one)).toHaveLength(200);
    expect(names(one).at(-1)).toBe('B');
    expect(one).toContain('1 more step is not drawn. The JSON view holds the whole plan.');
    const many = drawn(step('A', wide(250)), step('B', [step('C')]));
    expect(names(many).at(-1)).toBe('w198');
    expect(many).toContain('53 more steps are not drawn.');
  });

  it('draws 20 arguments of a step and 500 in all, and counts the rest', () => {
    const args = (html: string) => found(html, /(class="arg"><bdi>)/g).length;
    const twenty = drawn(step('A', [], 20));
    expect(args(twenty)).toBe(20);
    expect(twenty).not.toContain('not drawn');
    const over = drawn(step('A', [], 21));
    expect(args(over)).toBe(20);
    expect(over).toContain('1 more argument is not drawn.</span>');
    expect(over).toContain('1 more argument is not drawn. The JSON view holds the whole plan.</p>');
    const twenties = Array.from({ length: 25 }, (_, at) => step(`s${at}`, [], 20));
    const all = drawn(step('A', [step('B', [], 15), ...twenties]));
    expect(args(all)).toBe(500);
    // The last of them gets the five that are left.
    expect(found(all, /(\d+) more arguments are not drawn\.<\/span>/g)).toEqual(['15']);
    expect(found(all, /<p class="left-out">([^<]*)/g)).toEqual([
      '15 more arguments are not drawn. The JSON view holds the whole plan.',
    ]);
  });

  it('has one line at the foot for steps and arguments left out together', () => {
    const html = drawn(step('A', [], 22), ...Array.from({ length: 201 }, () => step('B')));
    expect(found(html, /<p class="left-out">([^<]*)/g)).toEqual([
      '2 more steps and 2 more arguments are not drawn. The JSON view holds the whole plan.',
    ]);
  });

  it('sets no step further in than the twelfth level', () => {
    const html = drawn(...chain(14));
    const lists = found(html, /<ul class="([^"]*)" role="list"/g);
    expect(lists.slice(11)).toEqual(['plan-steps', 'plan-steps flat', 'plan-steps flat']);
    // Every step says its level: to the eye only where the indent no longer does.
    const levels = [...html.matchAll(/<span class="(named|level)">Level (?:<!-- -->)?(\d+)/g)];
    expect(levels.map(([, how, level]) => `${how} ${level}`).slice(10)).toEqual([
      'named 11',
      'named 12',
      'level 13',
      'level 14',
    ]);
    expect(levels).toHaveLength(14);
  });
});
