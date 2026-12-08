import type { ConsolePageView } from '../api/types';
import type { NavCtx, NavItem } from './navModel';

export type Layout = 'admin' | 'staff' | 'profile';

/** The console layout a whoami role gets (issue #274). */
export function layoutFor(role: string | null): Layout {
  const r = (role ?? '').toLowerCase();
  if (r === 'admin') return 'admin';
  if (r === 'staff') return 'staff';
  return 'profile';
}

/** Router path of a page (the BrowserRouter basename is /ui). */
export function routerPath(page: ConsolePageView): string {
  return page.path.replace(/^\/ui(?=\/)/, '');
}

/** The Platform nav section: one group, one child per module page the caller may see. */
export function platformNavItems(pages: ConsolePageView[]): NavItem[] {
  if (pages.length === 0) return [];
  return [{
    id: 'platform',
    label: 'Platform',
    icon: 'config',
    children: pages.map(p => ({ id: `x-${p.module}-${p.id}`, label: p.label, icon: 'config', path: routerPath(p) })),
  }];
}

/** Nav context of a staff session: no telemetry or fleet entries, whatever the deployment has on, and
 *  only the Profile sections a staff session can load. */
export function staffNavCtx(): NavCtx {
  return { superuser: false, admin: false, telemetry: false, fleet: false, starlake: false, scope: { kind: 'all' }, staff: true };
}

/** Where a caller lands, and where a page they cannot see redirects: their first page, else
 *  their profile (spec section 8). */
export function landingPath(pages: ConsolePageView[]): string {
  return pages.length > 0 ? routerPath(pages[0]) : '/settings/profile';
}
