import type { ConsoleLinkView } from '../api/types';
import type { NavItem } from './navModel';

/** Who a console session is, for the modules' links: a tenant's user (its admins included), or
 *  platform staff, superusers included. */
export type LinkViewer = 'tenant' | 'staff';

/** The viewer kind of a session from its whoami facts: staff and superusers see staff links. */
export function linkViewer(who: { superuser: boolean; staff: boolean }): LinkViewer {
  return who.superuser || who.staff ? 'staff' : 'tenant';
}

/** The links meant for `viewer`: its audience's and everyone's, in the order the manager lists them. */
export function linksFor(links: ConsoleLinkView[], viewer: LinkViewer): ConsoleLinkView[] {
  return links.filter(l => l.audience === 'everyone' || l.audience === viewer);
}

/** Router path of the console panel that shows a link's page (the BrowserRouter basename is /ui). */
export function linkPanelPath(l: Pick<ConsoleLinkView, 'module' | 'id'>): string {
  return `/link/${l.module}/${l.id}`;
}

function linkItem(l: ConsoleLinkView): NavItem {
  return { id: `link-${l.module}-${l.id}`, label: l.label, icon: 'link', path: linkPanelPath(l) };
}

/** One top-level sidebar entry per `top` link meant for `viewer` (a link with no group is a top
 *  one). Each opens its page in a console panel (`LinkPanel`), the sidebar kept; the page behind it
 *  checks its own access. */
export function consoleLinkItems(links: ConsoleLinkView[], viewer: LinkViewer): NavItem[] {
  return linksFor(links, viewer).filter(l => (l.group ?? 'top') === 'top').map(linkItem);
}

/** The entries of the links meant for `viewer` that sit under a sidebar group, by the group's NAV
 *  id (`audit`); a group with no link is absent. */
export function groupedLinkItems(links: ConsoleLinkView[], viewer: LinkViewer): Record<string, NavItem[]> {
  const out: Record<string, NavItem[]> = {};
  for (const l of linksFor(links, viewer)) {
    if (l.group && l.group !== 'top') (out[l.group] ??= []).push(linkItem(l));
  }
  return out;
}

/** A copy of `nav` with each group's link entries appended to its children (the group's own
 *  visibility rules then apply to them); `nav` itself is left as it was. */
export function withGroupLinks(nav: NavItem[], byGroup: Record<string, NavItem[]>): NavItem[] {
  return nav.map(n => {
    const extra = byGroup[n.id];
    return extra?.length ? { ...n, children: [...(n.children ?? []), ...extra] } : n;
  });
}

/** The link `/link/<module>/<id>` names among `links` (the session's), or undefined. */
export function linkFor(
  links: ConsoleLinkView[],
  module: string | undefined,
  id: string | undefined,
): ConsoleLinkView | undefined {
  return links.find(l => l.module === module && l.id === id);
}
