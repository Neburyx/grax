/** The pictures of the page, as strokes of the text's colour, and the button that is one. */
import {
  type ComponentProps,
  type ReactNode,
  useEffect,
  useLayoutEffect,
  useRef,
  useState,
} from 'react';

const ICONS = {
  play: <path d="M4.5 3v10l8-5z" fill="currentColor" />,
  stop: <rect x="4" y="4" width="8" height="8" rx="1" fill="currentColor" />,
  schema: (
    <>
      <circle cx="4" cy="4" r="2" />
      <circle cx="12" cy="6" r="2" />
      <circle cx="6" cy="12.5" r="2" />
      <path d="M6 4.5l4 1M4.5 6l1 4.5M10.8 7.6l-3.4 3.4" />
    </>
  ),
  saved: <path d="M4 2.5h8v11l-4-3-4 3z" />,
  history: (
    <>
      <circle cx="8" cy="8" r="5.8" />
      <path d="M8 4.8V8l2.3 1.5" />
    </>
  ),
  sun: (
    <>
      <circle cx="8" cy="8" r="2.8" />
      <path d="M8 1.5v1.5M8 13v1.5M1.5 8H3M13 8h1.5M3.4 3.4l1 1M11.6 11.6l1 1M3.4 12.6l1-1M11.6 4.4l1-1" />
    </>
  ),
  moon: <path d="M13 9.5A5.5 5.5 0 1 1 6.5 3a4.5 4.5 0 0 0 6.5 6.5z" />,
  refresh: <path d="M13 8a5 5 0 1 1-1.5-3.6M13 2.5v3h-3" />,
  close: <path d="M4 4l8 8M12 4l-8 8" />,
  admin: (
    <>
      <path d="M2.5 4.5h6M11.5 4.5h2M2.5 11.5h2M7.5 11.5h6" />
      <circle cx="10" cy="4.5" r="1.5" />
      <circle cx="6" cy="11.5" r="1.5" />
    </>
  ),
  gauge: <path d="M2.5 11.5a5.8 5.8 0 1 1 11 0M8 10l2.8-3.6" />,
  index: (
    <>
      <path d="M2.5 4h6M2.5 8h4M2.5 12h6" />
      <circle cx="11.5" cy="8" r="2" />
    </>
  ),
  warn: <path d="M8 2.5l6 11H2zM8 6.5v3.5M8 12h.01" />,
  check: <path d="M3 8.5l3.2 3.2L13 4.5" />,
  pin: <path d="M5.5 2.5h5M6.5 2.5v4L4.5 9h7l-2-2.5v-4M8 9v4.5" />,
  up: <path d="M4 10l4-4 4 4" />,
  down: <path d="M4 6l4 4 4-4" />,
  download: <path d="M8 2.5v8M4.8 7.5L8 10.7l3.2-3.2M3 13.5h10" />,
  edit: <path d="M3 13l.6-2.8 7-7 2.2 2.2-7 7z" />,
  plus: <path d="M8 3.5v9M3.5 8h9" />,
  hide: <path d="M2 8s2.2-4 6-4 6 4 6 4-2.2 4-6 4-6-4-6-4zM3 13L13 3" />,
  eye: (
    <>
      <path d="M2 8s2.2-4 6-4 6 4 6 4-2.2 4-6 4-6-4-6-4z" />
      <circle cx="8" cy="8" r="1.8" />
    </>
  ),
  contract: <path d="M2.5 2.5L6 6M6 3v3H3M13.5 13.5L10 10M10 13v-3h3" />,
  target: (
    <>
      <circle cx="8" cy="8" r="5.5" />
      <circle cx="8" cy="8" r="1.5" />
    </>
  ),
  center: <path d="M8 2v3M8 11v3M2 8h3M11 8h3M8 6.5a1.5 1.5 0 1 1 0 3 1.5 1.5 0 0 1 0-3z" />,
  copy: <path d="M5.5 5.5h8v8h-8zM10.5 3v-.5h-8v8H3" />,
  minus: <path d="M3.5 8h9" />,
  dots: (
    <g fill="currentColor" stroke="none">
      <circle cx="3" cy="8" r="1.5" />
      <circle cx="8" cy="8" r="1.5" />
      <circle cx="13" cy="8" r="1.5" />
    </g>
  ),
  // A frame with all that is in it: not corners, which mean the full window.
  fit: (
    <>
      <rect x="2" y="2" width="12" height="12" rx="2" />
      <circle cx="8" cy="8" r="2" />
      <path d="M8 2v2.5M8 14v-2.5M2 8h2.5M14 8h-2.5" />
    </>
  ),
  reset: <path d="M5.5 2.5L2.5 5.5l3 3M2.5 5.5h7a4 4 0 0 1 0 8H6" />,
  fill: <path d="M2.5 5.5v-3h3M10.5 2.5h3v3M13.5 10.5v3h-3M5.5 13.5h-3v-3" />,
  unfill: <path d="M5.5 2.5v3h-3M13.5 5.5h-3v-3M10.5 13.5v-3h3M2.5 10.5h3v3" />,
  // A node with what is joined to it.
  links: (
    <>
      <circle cx="8" cy="8" r="2.6" fill="currentColor" />
      <circle cx="3" cy="3.5" r="1.4" />
      <circle cx="13" cy="4" r="1.4" />
      <circle cx="8.5" cy="14" r="1.4" />
      <path d="M4.1 4.5L6 6.3M11.9 4.9L10 6.4M8.3 10.6l.1 2" />
    </>
  ),
  spring: <path d="M1.5 8H3l1.5-4 2.3 8 2.4-8 2.3 8L13 8h1.5" />,
  params: (
    <path d="M10.5 4.8C9.8 3.8 8.8 3.5 8 3.5c-1.5 0-2.5.8-2.5 2 0 2.8 5 1.7 5 4.5 0 1.3-1.1 2-2.5 2-1.2 0-2.2-.5-2.8-1.5M8 2v12" />
  ),
  clock: (
    <>
      <circle cx="8" cy="8.5" r="5" />
      <path d="M8 5.8v2.7l1.8 1M6.5 1.5h3" />
    </>
  ),
  trash: <path d="M3 4.5h10M6 4.5v-2h4v2M4.5 4.5l.6 9h5.8l.6-9" />,
  lock: (
    <>
      <rect x="3.5" y="7" width="9" height="6.5" rx="1.5" />
      <path d="M5.5 7V5a2.5 2.5 0 0 1 5 0v2" />
    </>
  ),
} satisfies Record<string, ReactNode>;

export type IconName = keyof typeof ICONS;

/** Never the only name of anything: whatever holds it says what it does. */
export const Icon = ({ name }: { name: IconName }) => (
  <svg className="i" viewBox="0 0 16 16" aria-hidden="true">
    {ICONS[name]}
  </svg>
);

/** Its place: under its button, or over it where there is no room below, and within the window. */
function Tip({ text }: { text: string }) {
  const tip = useRef<HTMLSpanElement>(null);
  useLayoutEffect(() => {
    const element = tip.current;
    const button = element?.parentElement;
    if (!element || !button) return;
    const at = button.getBoundingClientRect();
    const { width, height } = element.getBoundingClientRect();
    const centre = at.left + (at.width - width) / 2;
    const below = at.bottom + height <= window.innerHeight;
    element.style.left = `${Math.max(4, Math.min(centre, window.innerWidth - width - 4))}px`;
    element.style.top = `${below ? at.bottom : at.top - height}px`;
  });
  return (
    <span ref={tip} className="tip" aria-hidden="true">
      <span>{text}</span>
    </span>
  );
}

interface Props extends Omit<ComponentProps<'button'>, 'type' | 'children' | 'aria-label'> {
  icon: IconName;
  /** Its accessible name. */
  label: string;
  /** What is shown on hover and focus, where it is shorter than the name. */
  tip?: string;
}

/**
 * A button that is a picture, with its name and a tooltip, shown on hover and on keyboard focus and
 * put away by `Esc`. Every other property is the button's own, `ref` among them.
 */
export function IconButton(props: Props) {
  const { icon, label, tip = label, className, onClick, ...button } = props;
  const [shown, setShown] = useState(false);
  useEffect(() => {
    if (!shown) return;
    const away = () => setShown(false);
    const key = (event: KeyboardEvent) => {
      if (event.key === 'Escape') away();
    };
    window.addEventListener('keydown', key, true);
    // It does not follow its button.
    window.addEventListener('scroll', away, true);
    return () => {
      window.removeEventListener('keydown', key, true);
      window.removeEventListener('scroll', away, true);
    };
  }, [shown]);
  return (
    <button
      {...button}
      type="button"
      className={className ? `icon-button ${className}` : 'icon-button'}
      aria-label={label}
      onMouseEnter={(event) => {
        setShown(true);
        button.onMouseEnter?.(event);
      }}
      onMouseLeave={(event) => {
        setShown(false);
        button.onMouseLeave?.(event);
      }}
      onFocus={(event) => {
        setShown(event.currentTarget.matches(':focus-visible'));
        button.onFocus?.(event);
      }}
      onBlur={(event) => {
        setShown(false);
        button.onBlur?.(event);
      }}
      onClick={(event) => {
        // A press on the tooltip is not one on the button.
        if ((event.target as Element).closest('.tip')) return;
        onClick?.(event);
      }}
    >
      <Icon name={icon} />
      {shown && <Tip text={tip} />}
    </button>
  );
}
