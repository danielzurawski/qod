import type { IconName, Rule } from '../nav/navModel';

/** Which Profile sections a session may load. A staff session reaches only whoami, logout and its
 *  own tokens, so every data-plane card (usage, statements, S3 credentials, recoverable tables) is off. */
export interface ProfileSections { usage: boolean; s3: boolean; recoverable: boolean }

export function profileSectionsFor(staff: boolean): ProfileSections {
  return { usage: !staff, s3: !staff, recoverable: !staff };
}

export type ProfileSectionId =
  | 'account' | 'password' | 'tokens' | 's3' | 'recover' | 'usage' | 'statements';

/** One Profile section: a page of its own at [[profileSectionPath]], and an entry under Profile in
 *  the sidebar. `rules` are the sidebar's visibility rules, and the page applies the same ones. */
export interface ProfileSectionDef { id: ProfileSectionId; label: string; icon: IconName; rules?: Rule[] }

export const PROFILE_SECTIONS: ProfileSectionDef[] = [
  { id: 'account', label: 'Account', icon: 'user' },
  { id: 'password', label: 'Change password', icon: 'key' },
  { id: 'tokens', label: 'Access tokens', icon: 'shield' },
  { id: 's3', label: 'S3 credentials', icon: 'database', rules: ['notStaff'] },
  { id: 'recover', label: 'Recover tables', icon: 'maintenance', rules: ['notStaff', 'notSuperuser'] },
  { id: 'usage', label: 'Usage', icon: 'usage', rules: ['notStaff'] },
  { id: 'statements', label: 'Recent statements', icon: 'statements', rules: ['notStaff'] },
];

export const DEFAULT_PROFILE_SECTION: ProfileSectionId = 'account';

export function profileSectionPath(id: ProfileSectionId): string {
  return `/settings/profile/${id}`;
}

/** Whether `id` names a section this session may open (the sidebar's rules, applied to a URL). */
export function profileSectionVisible(id: string | undefined, who: { staff: boolean; superuser: boolean }): boolean {
  const def = PROFILE_SECTIONS.find(s => s.id === id);
  if (!def) return false;
  return (def.rules ?? []).every(r =>
    r === 'notStaff' ? !who.staff : r === 'notSuperuser' ? !who.superuser : true);
}
