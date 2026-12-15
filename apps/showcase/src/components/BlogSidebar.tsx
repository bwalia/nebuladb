/**
 * Blog sidebar (Blog Sidebar Standard v1) for the showcase engineering blog:
 * On this page, Blog archive, Recent weeks, View full archive, Related links.
 * Everything is derived from the post list passed in — no literal dates,
 * counts or titles. Pure logic lives in ../tabs/blogArchive.ts.
 */
import { useEffect, useMemo, useState, type MouseEvent } from "react";
import {
  archiveHref,
  buildArchiveTree,
  currentPeriods,
  formatDayShort,
  monthName,
  postHref,
  recentWeeks,
  type ArchivePost,
  type TocEntry,
} from "../tabs/blogArchive";

export interface SidebarLink { title: string; href: string; date?: string }

const row =
  "flex min-h-11 min-w-0 flex-wrap items-center gap-x-2 rounded-md px-2 text-sm [overflow-wrap:anywhere] lg:min-h-8 " +
  "focus-visible:outline focus-visible:outline-2 focus-visible:outline-offset-1 focus-visible:outline-accent";
const link =
  "flex min-h-11 items-center self-stretch lg:min-h-8 " +
  "text-gray-700 hover:text-black hover:underline dark:text-muted dark:hover:text-ink " +
  "focus-visible:outline focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-accent rounded-sm";
const activeLink = "font-semibold text-gray-900 dark:text-accent";

function Count({ n }: { n: number }) {
  return (
    <span
      className="ml-auto shrink-0 rounded-full border border-gray-200 bg-gray-50 px-2 py-0.5 font-mono text-[11px] text-gray-600 dark:border-edge dark:bg-carbon-800 dark:text-muted"
      aria-label={`${n} post${n === 1 ? "" : "s"}`}
    >
      {n}
    </span>
  );
}

function SectionTitle({ children }: { children: string }) {
  return <h2 className="eyebrow mb-2 !text-gray-600 dark:!text-muted">{children}</h2>;
}

/* ------------------------------------------------------------------ */
/* On this page                                                        */
/* ------------------------------------------------------------------ */

export function TocList({
  toc,
  activeId,
  onJump,
  slug,
}: {
  toc: TocEntry[];
  activeId: string | null;
  onJump: (id: string, e: MouseEvent<HTMLAnchorElement>) => void;
  slug: string;
}) {
  return (
    <ul className="space-y-0.5 border-l border-gray-200 dark:border-edge">
      {toc.map((h) => {
        const on = h.id === activeId;
        return (
          <li key={h.id}>
            <a
              href={postHref(slug, h.id)}
              onClick={(e) => onJump(h.id, e)}
              aria-current={on ? "true" : undefined}
              className={`-ml-px flex min-h-11 items-center border-l-2 py-1 pr-2 text-[13px] leading-snug lg:min-h-0 ${
                h.level === 3 ? "pl-6" : "pl-3"
              } ${
                on
                  ? "border-accent " + activeLink
                  : "border-transparent text-gray-600 hover:text-black dark:text-muted dark:hover:text-ink"
              } focus-visible:outline focus-visible:outline-2 focus-visible:outline-accent`}
            >
              {h.text}
            </a>
          </li>
        );
      })}
    </ul>
  );
}

/* ------------------------------------------------------------------ */
/* Blog archive + recent weeks                                         */
/* ------------------------------------------------------------------ */

function Chevron({ open }: { open: boolean }) {
  return (
    <svg viewBox="0 0 24 24" width="14" height="14" aria-hidden="true" className={`transition-transform ${open ? "rotate-90" : ""}`}>
      <path d="M9 6l6 6-6 6" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round" />
    </svg>
  );
}

export interface ArchiveSelection { year?: number; month?: number; week?: string }

function BlogArchive({ posts, openYear, selected }: { posts: ArchivePost[]; openYear?: number; selected: ArchiveSelection }) {
  const tree = useMemo(() => buildArchiveTree(posts), [posts]);
  const { week, month } = useMemo(() => currentPeriods(posts, new Date()), [posts]);
  const [open, setOpen] = useState<Record<number, boolean>>({});
  useEffect(() => setOpen(openYear ? { [openYear]: true } : {}), [openYear]);

  return (
    <nav aria-label="Blog archive" className="py-4">
      <SectionTitle>Blog archive</SectionTitle>
      <ul className="mb-2">
        <li className={row}>
          <span className="w-20 shrink-0 text-xs text-gray-500 dark:text-faint">This week</span>
          {week.count ? (
            <a className={link} href={archiveHref({ week: week.start })}>{week.label}</a>
          ) : (
            <span className="text-gray-600 dark:text-muted">{week.label}</span>
          )}
          <Count n={week.count} />
        </li>
        <li className={row}>
          <span className="w-20 shrink-0 text-xs text-gray-500 dark:text-faint">This month</span>
          {month.count ? (
            <a className={link} href={archiveHref({ year: month.year, month: month.month })}>{month.label}</a>
          ) : (
            <span className="text-gray-600 dark:text-muted">{month.label}</span>
          )}
          <Count n={month.count} />
        </li>
      </ul>
      <ul>
        {tree.map((y) => {
          const isOpen = !!open[y.year];
          const id = `blog-archive-${y.year}`;
          const yearOn = selected.year === y.year && !selected.month;
          return (
            <li key={y.year}>
              <div className={row}>
                <button
                  type="button"
                  aria-expanded={isOpen}
                  aria-controls={id}
                  aria-label={`${isOpen ? "Hide" : "Show"} months in ${y.year}`}
                  onClick={() => setOpen((o) => ({ ...o, [y.year]: !isOpen }))}
                  className="-ml-2 flex h-11 w-11 shrink-0 items-center justify-center rounded-md text-gray-500 hover:bg-gray-100 dark:text-muted dark:hover:bg-carbon-800 lg:h-8 lg:w-8 focus-visible:outline focus-visible:outline-2 focus-visible:outline-accent"
                >
                  <Chevron open={isOpen} />
                </button>
                <a className={`${link} ${yearOn ? activeLink : ""}`} href={archiveHref({ year: y.year })} aria-current={yearOn ? "page" : undefined}>
                  {y.year}
                </a>
                <Count n={y.count} />
              </div>
              <ul id={id} hidden={!isOpen} className="ml-7 lg:ml-6">
                {y.months.map((m) => {
                  const on = selected.year === y.year && selected.month === m.month;
                  return (
                    <li key={m.month} className={row}>
                      <a className={`${link} ${on ? activeLink : ""}`} href={archiveHref({ year: y.year, month: m.month })} aria-current={on ? "true" : undefined}>
                        {monthName(m.month)}
                      </a>
                      <Count n={m.count} />
                    </li>
                  );
                })}
              </ul>
            </li>
          );
        })}
      </ul>
    </nav>
  );
}

function RecentWeeks({ posts, activeWeek }: { posts: ArchivePost[]; activeWeek?: string }) {
  const weeks = useMemo(() => recentWeeks(posts, 4), [posts]);
  if (!weeks.length) return null;
  return (
    <nav aria-label="Recent weeks" className="py-4">
      <SectionTitle>Recent weeks</SectionTitle>
      <ul>
        {weeks.map((w) => {
          const on = w.start === activeWeek;
          return (
            <li key={w.start} className={row}>
              <a className={`${link} ${on ? activeLink : ""}`} href={archiveHref({ week: w.start })} aria-current={on ? "page" : undefined}>
                {w.label}
              </a>
              <Count n={w.count} />
            </li>
          );
        })}
      </ul>
    </nav>
  );
}

/* ------------------------------------------------------------------ */
/* Sidebar                                                             */
/* ------------------------------------------------------------------ */

export function BlogSidebar({
  posts,
  toc = [],
  activeId = null,
  onJump,
  slug,
  openYear,
  selected = {},
  related = [],
}: {
  posts: ArchivePost[];
  toc?: TocEntry[];
  activeId?: string | null;
  onJump?: (id: string, e: MouseEvent<HTMLAnchorElement>) => void;
  slug?: string;
  openYear?: number;
  selected?: ArchiveSelection;
  related?: SidebarLink[];
}) {
  return (
    <aside
      aria-label="Blog sidebar"
      className="mt-8 divide-y divide-gray-200 dark:divide-edge lg:sticky lg:top-0 lg:mt-0 lg:max-h-[calc(100vh-7rem)] lg:self-start lg:overflow-y-auto lg:pr-1"
    >
      {toc.length >= 2 && onJump && slug && (
        <nav aria-label="On this page" className="hidden pb-4 lg:block">
          <SectionTitle>On this page</SectionTitle>
          <TocList toc={toc} activeId={activeId} onJump={onJump} slug={slug} />
        </nav>
      )}
      <BlogArchive posts={posts} openYear={openYear} selected={selected} />
      <RecentWeeks posts={posts} activeWeek={selected.week} />
      <div className="py-4">
        <a
          href={archiveHref()}
          className="inline-flex min-h-11 items-center text-sm font-medium text-gray-900 hover:underline dark:text-accent lg:min-h-8 focus-visible:outline focus-visible:outline-2 focus-visible:outline-accent rounded-sm"
        >
          View full archive →
        </a>
      </div>
      {related.length > 0 && (
        <nav aria-label="Related links" className="py-4">
          <SectionTitle>Related links</SectionTitle>
          <ul className="space-y-1">
            {related.map((r) => (
              <li key={r.href} className="flex min-h-11 flex-col justify-center lg:min-h-8">
                <a className={`${link} py-1 text-sm leading-snug`} href={r.href}>{r.title}</a>
                {r.date && (
                  <time dateTime={r.date} className="font-mono text-[11px] text-gray-500 dark:text-faint">
                    {formatDayShort(r.date)}
                  </time>
                )}
              </li>
            ))}
          </ul>
        </nav>
      )}
    </aside>
  );
}
