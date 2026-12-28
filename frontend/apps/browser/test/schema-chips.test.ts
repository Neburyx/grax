import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it, vi } from 'vitest';
import { SchemaPanel } from '../src/views/schema-panel.tsx';

const long = 'A'.repeat(1_000);

vi.mock('../src/state/schema.ts', () => {
  const read = {
    state: 'read',
    labels: [`${'A'.repeat(1_000)}X`, `${'A'.repeat(1_000)}Y`],
    relationshipTypes: [],
    propertyKeys: [],
  };
  return {
    subscribe: () => () => {},
    get: () => read,
    isStale: () => false,
    reload: async () => 'same',
  };
});

describe('long names of the schema that differ at their end', () => {
  it('differ as they are seen, on hover and as they are spoken', () => {
    const markup = renderToStaticMarkup(
      createElement(SchemaPanel, { put: () => {}, insert: () => {} }),
    );
    for (const end of ['X', 'Y']) {
      // Spoken and hovered, 200 characters of the name; drawn, 49.
      const said = `${long.slice(0, 100)}…${long.slice(0, 98)}${end}`;
      expect(markup).toContain(`aria-label="Write a query for ${said}"`);
      expect(markup).toContain(`title="Write a query for ${said}"`);
      expect(markup).toContain(`<bdi>${long.slice(0, 24)}…${long.slice(0, 23)}${end}</bdi>`);
    }
  });
});
