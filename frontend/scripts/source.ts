// Vite's parser is the one TypeScript-aware parser among the pinned tools.
export interface Node {
  type: string;
  [key: string]: unknown;
}

export async function syntaxNodes(path: string, source: string): Promise<Node[]> {
  // Loaded here so that the gate starts before anything is installed.
  const { parseSync } = await import('vite');
  const { program, errors } = parseSync(path, source);
  if (errors.length > 0) throw new Error(`${path}: ${errors[0]?.message}`);
  const found: Node[] = [];
  const visit = (value: unknown): void => {
    if (Array.isArray(value)) {
      for (const item of value) visit(item);
    } else if (value !== null && typeof value === 'object') {
      if (typeof (value as Node).type === 'string') found.push(value as Node);
      for (const child of Object.values(value)) visit(child);
    }
  };
  visit(program);
  return found;
}

/** The expression inside parentheses and type-only wrappers. */
export function bare(value: unknown): Node | undefined {
  let node = value as Node | undefined;
  while (node && /^(ParenthesizedExpression|TS\w+(Expression|Assertion))$/.test(node.type)) {
    node = node.expression as Node;
  }
  return node;
}

/** The value of `'a'` or a template literal without substitutions; a name is not a value. */
export function literalText(value: unknown): string | undefined {
  const node = bare(value);
  if (node?.type === 'Literal') return typeof node.value === 'string' ? node.value : undefined;
  if (node?.type === 'TemplateLiteral' && (node.expressions as Node[]).length === 0) {
    return (node.quasis as { value: { cooked: string } }[])[0]?.value.cooked;
  }
  return undefined;
}

/** The name a member or object key reads; undefined when it is computed and not a literal. */
export function propertyName(key: unknown, computed: unknown): string | undefined {
  const node = key as Node | undefined;
  if (!computed && node?.type === 'Identifier') return node.name as string;
  return literalText(node);
}

export interface Tag {
  /** The whole match; a `<` alone where what follows it cannot be read. */
  text: string;
  /** Empty for a comment and a declaration. */
  name: string;
  index: number;
  attributes: { key: string; value: string; double: boolean }[];
}

/** The tags of HTML or SVG: a `>` inside a quoted value ends none. */
export function markupTags(source: string): Tag[] {
  const markup =
    /<!--(?:-?>|[\s\S]*?--!?>)|<!doctype[^[>]*>|<\?xml\s[^>]*\?>|<\/?([a-z][\w:.-]*)((?:[^<>"']|"[^"]*"|'[^']*')*)>|</gi;
  const attribute = /([^\s/="'<>]+)(?:\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s"'=<>`]+)))?/g;
  return [...source.matchAll(markup)].map((match) => {
    const [text, name = '', attributes = ''] = match;
    return {
      text,
      name,
      index: match.index,
      attributes: [...attributes.matchAll(attribute)].map(
        ([, key = '', double, single, plain]) => ({
          key: key.toLowerCase(),
          value: double ?? single ?? plain ?? '',
          double: double !== undefined,
        }),
      ),
    };
  });
}
