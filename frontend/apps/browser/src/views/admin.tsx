/**
 * The admin pages: their navigation, the head of each, and what stands under it. Mounted only while
 * Admin is open; what it must remember is in `state/`.
 */
import { type ComponentType, useEffect, useRef } from 'react';
import { AdminIndexes } from './admin-indexes.tsx';
import { AdminOverview } from './admin-overview.tsx';
import { AdminSchema } from './admin-schema.tsx';
import { Fresh } from './fresh.tsx';
import { Icon, type IconName } from './icon.tsx';
import { IndexCreate } from './index-create.tsx';
import { Stale } from './stale.tsx';

export type AdminPage = 'overview' | 'schema' | 'indexes';

const Indexes = () => (
  <>
    <IndexCreate />
    <AdminIndexes />
  </>
);

const PAGES: Record<
  AdminPage,
  { title: string; icon: IconName; lead?: string; Body: ComponentType }
> = {
  overview: { title: 'Overview', icon: 'gauge', Body: AdminOverview },
  schema: {
    title: 'Schema',
    icon: 'schema',
    lead: 'Every name the database has used. Names stay listed after their last use, and the server keeps no counts.',
    Body: AdminSchema,
  },
  indexes: {
    title: 'Indexes',
    icon: 'index',
    lead: 'An index finds nodes of one label by the value of one property.',
    Body: Indexes,
  },
};

interface Props {
  page: AdminPage;
  onPage: (page: AdminPage) => void;
  stale: boolean;
}

export function Admin({ page, onPage, stale }: Props) {
  const heading = useRef<HTMLHeadingElement>(null);
  const { title, lead, Body } = PAGES[page];
  // To the page's heading, when Admin opens and at each change of page.
  useEffect(() => {
    if (page) heading.current?.focus();
  }, [page]);
  return (
    <div className="admin">
      <nav className="anav" aria-label="Admin">
        <h2>Admin</h2>
        {Object.entries(PAGES).map(([id, { title, icon }]) => (
          <button
            key={id}
            type="button"
            aria-current={id === page ? 'page' : undefined}
            onClick={() => onPage(id as AdminPage)}
          >
            <Icon name={icon} />
            {title}
          </button>
        ))}
        <p className="anav-foot">
          Address
          <br />
          <span className="mono">{window.location.host}</span>
        </p>
      </nav>
      {/* One for each page, so that the next starts at its top. */}
      <main key={page} className="admin-page" aria-labelledby="admin-title">
        {stale && <Stale />}
        <header className="ph">
          <div className="ph-text">
            <h1 id="admin-title" ref={heading} tabIndex={-1}>
              {title}
            </h1>
            {lead && <p>{lead}</p>}
          </div>
          <Fresh />
        </header>
        <Body />
      </main>
    </div>
  );
}
