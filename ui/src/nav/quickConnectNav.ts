import type { NavItem } from './navModel';
import { legacyRedirect } from './legacy';
import { scopePrefix, type Scope } from './scope';

/** Router path of the Quick Connect page (the BrowserRouter basename is /ui). */
export const CONNECT_PATH = '/connect';

/** The Quick Connect entry, at the top of a tenant member's sidebar. A superuser or a staff user has
 *  no tenant to connect to. */
export const QUICK_CONNECT_NAV: NavItem[] = [
  { id: 'connect', label: 'Quick Connect', icon: 'link', path: CONNECT_PATH, rules: ['notStaff', 'notSuperuser'] },
];

/** Where a tenant user (the profile layout) lands, and where its unknown paths go. */
export function profileLanding(): string {
  return CONNECT_PATH;
}

/** Where the admin layout's catch-all sends `pathname`. An old bookmark goes to its new home, as
 *  before; the bare console (where signing in lands) and any other path go to the landing: Quick
 *  Connect for a tenant admin, the default scope's dashboard for a superuser. */
export function adminCatchAll(pathname: string, search: string, def: Scope, superuser: boolean): string {
  if (superuser) return legacyRedirect(pathname, search, def) ?? `${scopePrefix(def)}/dashboard`;
  const root = pathname.split('/').every(s => s === '');
  return root ? CONNECT_PATH : (legacyRedirect(pathname, search, def) ?? CONNECT_PATH);
}
