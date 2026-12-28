import { createElement, type ReactElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import type { Controller, Entry } from '../src/state/controller.ts';
import { Card } from '../src/views/card.tsx';
import { hold, type Tab, type View, Views } from '../src/views/views.tsx';

/** The two views that are not this seam's own stand in here as fixed markup. */
const graph = vi.hoisted(() => ({ offers: false, asked: 0 }));
vi.mock('../src/views/graph-view.tsx', () => ({
  offersGraph: () => {
    graph.asked++;
    return graph.offers;
  },
  GraphView: ({ id }: { id: number }) =>
    createElement('section', { 'aria-label': `the graph of ${id}` }),
  stopLayout: () => {},
}));
vi.mock('../src/views/plan-view.tsx', () => ({
  PlanView: ({ id }: { id: number }) =>
    createElement('section', { 'aria-label': `the plan of ${id}` }),
}));

beforeEach(() => {
  graph.offers = false;
  graph.asked = 0;
});

const END: NonNullable<Entry['end']> = { mark: 'Complete', said: [] };
const ROWS: Pick<Entry, 'table' | 'count'> = {
  table: {
    columns: ['n'],
    rows: [[{ type: 'node', db: 'd', id: '1', labels: [], props: new Map() }]],
  },
  count: 1,
};
const PLAN: Pick<Entry, 'plan'> = {
  plan: { segments: [{ id: 0n, name: 'EmptyScan', args: [], profile: null, children: [] }] },
};

/** The tabs of a card that holds this, the chosen one, and what is drawn under them. */
function drawn(holds: Partial<Entry>) {
  const card = createElement(Card, {
    entry: { id: 7, statement: 'RETURN 1', ...holds },
    offers: false,
    onReadOnly: () => {},
    onStop: () => {},
    onClose: () => {},
    onPut: () => {},
    controller: { get: () => ({}), subscribe: () => () => {} } as unknown as Controller,
  });
  const markup = renderToStaticMarkup(card);
  const tabs = [...markup.matchAll(/<button[^>]*role="tab"[^>]*>([^<]*)<\/button>/g)];
  const panel =
    /role="tabpanel"[^>]*><(?:section|div)[^>]*?(?:aria-label="([^"]*)"|class="([^"]*)")/;
  return {
    tabs: tabs.map(([, label]) => label),
    chosen: tabs.filter(([tab]) => tab.includes('aria-selected="true"')).map(([, label]) => label),
    panel: panel.exec(markup)?.slice(1).find(Boolean),
    markup,
  };
}

describe('the tabs a card gives its result', () => {
  it('are Table and JSON for rows, the table first, while the graph view offers nothing', () => {
    const card = drawn({ ...ROWS, end: END });
    expect(card.tabs).toEqual(['Table', 'JSON']);
    expect(card.chosen).toEqual(['Table']);
    expect(card.markup).toContain('aria-label="Result 7 as a table"');
    expect(graph.asked).toBe(1);
  });

  it('are Plan and JSON for a plan, the plan first', () => {
    const card = drawn({ ...PLAN, end: END });
    expect(card.tabs).toEqual(['Plan', 'JSON']);
    expect(card.chosen).toEqual(['Plan']);
    expect(card.panel).toBe('the plan of 7');
    expect(card.markup).toContain('aria-labelledby="tab-7-plan"');
  });

  it('put Graph first where the graph view offers it for an ended result', () => {
    graph.offers = true;
    const card = drawn({ ...ROWS, end: END });
    expect(card.tabs).toEqual(['Graph', 'Table', 'JSON']);
    expect(card.chosen).toEqual(['Graph']);
    expect(card.panel).toBe('the graph of 7');
  });

  it('ask for no graph of a running result', () => {
    graph.offers = true;
    const card = drawn(ROWS);
    expect(card.tabs).toEqual(['Table', 'JSON']);
    expect(graph.asked).toBe(0);
  });

  it('are none for a result that holds nothing', () => {
    const card = drawn({ end: END });
    expect(card.tabs).toEqual([]);
    expect(card.markup).not.toContain('tabpanel');
  });
});

describe('the tab that is shown', () => {
  const tabs: [Tab, ...Tab[]] = [
    { view: 'graph', draw: () => 'the drawing' },
    { view: 'table', draw: () => 'the rows' },
  ];
  const shown = (view: View | undefined) =>
    renderToStaticMarkup(
      createElement(Views, { id: 1, tabs, view, onView: () => {}, onHold: () => {} }),
    );

  it.each([
    ['the chosen one', 'table', 'table', 'the rows'],
    ['the first with none chosen', undefined, 'graph', 'the drawing'],
    ['the first where the chosen one is not there', 'plan', 'graph', 'the drawing'],
  ] as const)('is %s', (_, view, id, text) => {
    expect(shown(view)).toContain(`aria-labelledby="tab-1-${id}">${text}</div>`);
  });
});

describe('an arrow on the tabs', () => {
  const tabs: [Tab, ...Tab[]] = [
    { view: 'graph', draw: () => null },
    { view: 'table', draw: () => null },
    { view: 'json', draw: () => null },
  ];
  type Key = { key: string; shiftKey?: true };

  /** The views chosen and focused by the key, pressed with this view shown. */
  function pressed(view: View, event: Key) {
    const chosen: View[] = [];
    const focused: string[] = [];
    // `Views` holds no state: it is called as it is, and its tab list's handler with it.
    const onView = (to: View) => chosen.push(to);
    const drawn = Views({ id: 3, tabs, view, onView, onHold: () => {} });
    const [list] = (drawn.props as { children: [ReactElement, ReactElement] }).children;
    (list.props as { onKeyDown: (event: unknown) => void }).onKeyDown({
      ...event,
      preventDefault: () => {},
      currentTarget: {
        querySelector: (id: string) => ({ focus: () => focused.push(id) }),
      },
    });
    return { chosen, focused };
  }

  it.each([
    ['right, to the next', 'table', 'ArrowRight', 'json'],
    ['left, to the one before', 'table', 'ArrowLeft', 'graph'],
    ['right from the last, to the first', 'json', 'ArrowRight', 'graph'],
    ['left from the first, to the last', 'graph', 'ArrowLeft', 'json'],
  ] as const)('goes %s', (_, from, key, to) => {
    expect(pressed(from, { key })).toEqual({ chosen: [to], focused: [`#tab-3-${to}`] });
  });

  it('keeps its own meaning with a key held, and other keys choose nothing', () => {
    expect(pressed('table', { key: 'ArrowRight', shiftKey: true }).chosen).toEqual([]);
    expect(pressed('table', { key: 'ArrowDown' }).chosen).toEqual([]);
  });
});

describe('a view that is used', () => {
  const tabs: [Tab, ...Tab[]] = [
    { view: 'table', draw: () => null },
    { view: 'json', draw: () => null },
  ];
  type Handlers = Record<string, (() => void) | undefined>;

  it.each([
    ['the focus on the tab list', 0, 'onFocus'],
    ['the focus under the tabs', 1, 'onFocus'],
    ['a scroll of a box under the tabs', 1, 'onScrollCapture'],
  ])('is said to be held on %s', (_, part, handler) => {
    const held: View[] = [];
    // None is chosen, so the first is what is shown and held.
    const onHold = (view: View) => held.push(view);
    const drawn = Views({ id: 3, tabs, view: undefined, onView: () => {}, onHold });
    const { children } = drawn.props as { children: ReactElement<Handlers>[] };
    children[part]?.props[handler]?.();
    expect(held).toEqual(['table']);
  });

  it('counts as chosen where none was, and leaves a choice as it is', () => {
    expect(hold('table')(undefined)).toBe('table');
    // An arrow chooses, then moves the focus while the old view is still the one shown.
    expect(hold('table')('json')).toBe('json');
  });
});
