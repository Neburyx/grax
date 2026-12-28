/** A small panel at a chip, in which the reader says how a label's nodes or a type's lines look. */
import { inkOn } from '@grax/graph-view';
import { type KeyboardEvent, useId, useLayoutEffect, useRef, useSyncExternalStore } from 'react';
import { createPortal } from 'react-dom';
import { shorten } from '../shorten.ts';
import {
  choose,
  type Kind,
  labelSlot,
  type Style,
  styles,
  subscribeStyles,
  unkept,
} from '../state/label-colours.ts';

/** The colours to be chosen from: each is told from both canvases, with black or white on it. */
export const SWATCHES = [
  ['Blue', '#4c6ef5'],
  ['Cyan', '#1098ad'],
  ['Teal', '#0ca678'],
  ['Green', '#37b24d'],
  ['Lime', '#74b816'],
  ['Amber', '#f59f00'],
  ['Orange', '#f76707'],
  ['Red', '#e03131'],
  ['Pink', '#d6336c'],
  ['Purple', '#ae3ec9'],
  ['Violet', '#7048e8'],
  ['Slate', '#868e96'],
] as const;
/** Where the reader's own colour starts: none of the swatches, so that it is told from them. */
const OWN = '#8d6e53';
/** The five sizes of a node, as shares of the standard one, which is the third. */
export const SIZES = [0.7, 0.85, 1, 1.25, 1.5] as const;
const SIZE_NAMES = ['Very small', 'Small', 'Standard', 'Large', 'Very large'];
/** Of the five thicknesses of a line, the first is the standard one. */
const WIDTHS = [1, 2, 3, 4.5, 6];
const WIDTH_NAMES = ['Standard', 'Medium', 'Thick', 'Thicker', 'Thickest'];
/** A property's name, or the label, takes no more room than this. */
const NAME = 40;
/** And no more properties than this are listed. */
export const MOST_PROPERTIES = 200;
const EDGE = 8;

/** Why a choice holds until the reload alone. */
const NOT_KEPT = {
  long: 'Not remembered: the name is too long',
  full: 'Not remembered: the store is full',
  refused: 'Not remembered: the browser refused to store it',
};

/** Text of the database as it is shown: cut in its middle, unseen characters as escapes. */
const shown = (text: string) => shorten(text, NAME);

/** Fills an element with a chosen colour, set by script: the content policy refuses markup's. */
export const tinted =
  (colour: string | undefined) => (element: HTMLElement | SVGElement | null) => {
    if (!element) return;
    element.style.backgroundColor = colour ?? '';
    element.style.color = colour ? inkOn(colour) : '';
  };

/** What is chosen, here and now. */
export const useStyles = () => useSyncExternalStore(subscribeStyles, styles, styles);

interface Props {
  kind: Kind;
  name: string;
  /** The properties seen on its nodes or relationships in this result. */
  properties: readonly string[];
  /** The chip it was asked from. */
  anchor: HTMLElement;
  /** `back` where the focus is to go to the chip. */
  onClose: (back: boolean) => void;
}

interface Option {
  value: string;
  name: string;
  title?: string;
}

/** One choice of several: radio buttons, which the arrows go through. */
function Choice({ legend, name, options, value, look, onChange, children }: ChoiceProps) {
  return (
    <fieldset>
      <legend>{legend}</legend>
      <div className={`style-${name}`}>
        {options.map((option, at) => (
          <label key={option.value} title={option.title}>
            <input
              type="radio"
              name={`style-${name}`}
              checked={value === option.value}
              aria-label={option.title ?? option.name}
              onChange={() => onChange(option.value)}
            />
            {look ? look(at) : <span>{option.name}</span>}
          </label>
        ))}
        {children}
      </div>
    </fieldset>
  );
}

interface ChoiceProps {
  legend: string;
  name: 'text' | 'colour' | 'step';
  options: Option[];
  value: string;
  /** What stands in place of an option's name. */
  look?: (at: number) => React.ReactNode;
  onChange: (value: string) => void;
  /** More of the same choice, after the options. */
  children?: React.ReactNode;
}

interface OwnProps {
  /** The reader's own colour, where one is in use. */
  colour: string | undefined;
  onChange: (colour: string) => void;
}

/**
 * The last circle of the colours: the reader's own. A press on it opens the browser's picker, whose
 * label it is; by keyboard it is one of the radio buttons, and Space or Enter opens the picker.
 */
function OwnColour({ colour, onChange }: OwnProps) {
  const id = useId();
  const picker = useRef<HTMLInputElement>(null);
  // Kept while another colour is tried, so that coming back does not lose it.
  const last = useRef(colour ?? OWN);
  if (colour) last.current = colour;
  return (
    <span className="style-mine" title="Your own colour">
      <input
        type="radio"
        name="style-colour"
        checked={colour !== undefined}
        aria-label="Your own colour"
        onChange={() => onChange(last.current)}
        onKeyDown={(event) => {
          if (event.key !== ' ' && event.key !== 'Enter') return;
          event.preventDefault();
          picker.current?.click();
        }}
      />
      {/* biome-ignore lint/a11y/noLabelWithoutControl: the picker below is its input, by id. */}
      <label
        htmlFor={id}
        className="style-swatch style-rainbow"
        ref={(element) => {
          // Its own colour in the middle, the rainbow left as a rim.
          if (element) {
            element.style.background = colour
              ? `radial-gradient(circle closest-side, ${colour} 62%, transparent 66%), var(--rainbow)`
              : '';
          }
        }}
      />
      <input
        ref={picker}
        id={id}
        className="style-picker"
        type="color"
        tabIndex={-1}
        aria-label="Your own colour"
        value={last.current}
        onChange={(event) => onChange(event.currentTarget.value)}
      />
    </span>
  );
}

export function StylePanel({ kind, name, properties, anchor, onClose }: Props) {
  const panel = useRef<HTMLDivElement>(null);
  const style: Style = useStyles()[kind].get(name) ?? {};
  const close = useRef(onClose);
  close.current = onClose;
  const node = kind === 'label';
  const set = (change: Style | undefined) => choose(kind, name, change);

  useLayoutEffect(() => {
    const element = panel.current;
    if (!element) return;
    const at = anchor.getBoundingClientRect();
    const { offsetWidth: width, offsetHeight: height } = element;
    const { clientWidth, clientHeight } = document.documentElement;
    // Below its chip, else above it, and always inside the window.
    const below = at.bottom + 6 + height <= clientHeight - EDGE;
    const top = below ? at.bottom + 6 : at.top - 6 - height;
    element.style.left = `${Math.max(EDGE, Math.min(at.left, clientWidth - width - EDGE))}px`;
    element.style.top = `${Math.max(EDGE, Math.min(top, clientHeight - height - EDGE))}px`;
    element.querySelector<HTMLElement>('input:checked')?.focus({ preventScroll: true });
  }, [anchor]);

  useLayoutEffect(() => {
    const away = (event: Event) => {
      const at = event.target as Node;
      // The chip closes it by its own press.
      if (!panel.current?.contains(at) && !anchor.contains(at)) close.current(false);
    };
    const resized = () => close.current(false);
    addEventListener('pointerdown', away, true);
    // The page scrolled under it would leave it beside another chip.
    addEventListener('scroll', away, true);
    addEventListener('resize', resized);
    return () => {
      removeEventListener('pointerdown', away, true);
      removeEventListener('scroll', away, true);
      removeEventListener('resize', resized);
    };
  }, [anchor]);

  const press = (event: KeyboardEvent) => {
    // Nothing of the panel's is heard by what it was asked from.
    event.stopPropagation();
    if (event.key === 'Escape') {
      event.preventDefault();
      return close.current(true);
    }
    if (event.key !== 'Tab') return;
    // The focus stays in the panel, round from each end.
    const stops = [
      ...(panel.current?.querySelectorAll<HTMLInputElement>('input, button') ?? []),
    ].filter((each) => each.tabIndex >= 0 && (each.type !== 'radio' || each.checked));
    const at = stops.indexOf(document.activeElement as HTMLInputElement);
    const next = stops[(at + (event.shiftKey ? stops.length - 1 : 1)) % stops.length];
    event.preventDefault();
    next?.focus();
  };

  // The one that stands for no choice, and what the page then does.
  const named = properties.includes('name') ? 'name' : 'id';
  const texts: Option[] = [
    { value: '', name: node ? `Automatic (${named})` : 'Type (standard)' },
    ...properties.map((key) => ({ value: `p:${key}`, name: shown(key) })),
    ...(node
      ? [
          { value: 'id', name: 'Id' },
          { value: 'label', name: 'Label' },
        ]
      : []),
  ];
  // A property that was chosen elsewhere and is not seen here stays listed.
  if (style.text && !texts.some(({ value }) => value === style.text)) {
    texts.push({ value: style.text, name: shown(style.text.replace(/^p:/, '')) });
  }
  const standard = node ? `var(--graph-n${labelSlot(name)})` : 'var(--graph-edge)';
  const colours: Option[] = [
    { value: '', name: 'Standard', title: node ? 'Standard colour' : 'Standard grey' },
    ...SWATCHES.map(([title, value]) => ({ value, name: title, title })),
  ];
  const own = SWATCHES.some(([, value]) => value === style.colour) ? undefined : style.colour;
  const steps: Option[] = (node ? SIZE_NAMES : WIDTH_NAMES).map((title, at) => ({
    value: String(at + 1),
    name: title,
    title,
  }));
  const usual = node ? 3 : 1;
  const why = unkept(kind, name);

  return createPortal(
    <div
      ref={panel}
      className="style-panel"
      data-graph-over=""
      role="dialog"
      aria-label={`Style ${shown(name)}`}
      tabIndex={-1}
      onKeyDown={press}
      onContextMenu={(event) => event.stopPropagation()}
    >
      <h3>{shown(name)}</h3>
      <Choice
        legend={node ? 'Text in the node' : 'Text on the line'}
        name="text"
        options={texts}
        value={style.text ?? ''}
        onChange={(value) => set({ text: value || undefined } as Style)}
      />
      <Choice
        legend="Colour"
        name="colour"
        options={colours}
        value={style.colour ?? ''}
        look={(at) => (
          <span
            className="style-swatch"
            ref={(element) => {
              if (element) element.style.background = colours[at]?.value || standard;
            }}
          />
        )}
        onChange={(value) => set({ colour: value || undefined } as Style)}
      >
        <OwnColour colour={own} onChange={(colour) => set({ colour })} />
      </Choice>
      <Choice
        legend={node ? 'Size' : 'Thickness'}
        name="step"
        options={steps}
        value={String(style.step ?? usual)}
        look={(at) => (
          <svg viewBox="0 0 32 32" aria-hidden="true">
            {node ? (
              <circle cx="16" cy="16" r={10 * (SIZES[at] as number)} />
            ) : (
              <rect x="3" y={16 - (WIDTHS[at] as number) / 2} width="26" height={WIDTHS[at]} />
            )}
          </svg>
        )}
        onChange={(value) =>
          set({ step: Number(value) === usual ? undefined : Number(value) } as Style)
        }
      />
      <button type="button" onClick={() => set(undefined)}>
        Back to standard
      </button>
      {/* There before what it says, so that a change is read out. */}
      <p role="status" className="style-unkept">
        {why && NOT_KEPT[why]}
      </p>
    </div>,
    document.body,
  );
}
