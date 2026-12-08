import { describe, expect, it } from 'vitest';
import { profileSectionPath, profileSectionVisible, profileSectionsFor } from './profileSections';

describe('profileSectionsFor', () => {
  it('shows every data-plane card to a non-staff session', () => {
    expect(profileSectionsFor(false)).toEqual({ usage: true, s3: true, recoverable: true });
  });
  it('hides them all from staff', () => {
    expect(profileSectionsFor(true)).toEqual({ usage: false, s3: false, recoverable: false });
  });
});

describe('profileSectionVisible', () => {
  const user = { staff: false, superuser: false };
  it('opens every section to a tenant user', () => {
    for (const id of ['account', 'password', 'tokens', 's3', 'recover', 'usage', 'statements']) {
      expect(profileSectionVisible(id, user)).toBe(true);
    }
  });
  it('keeps staff to account, password and tokens, and superusers away from recover', () => {
    const staff = { staff: true, superuser: false };
    expect(['account', 'password', 'tokens', 's3', 'recover', 'usage', 'statements']
      .filter(id => profileSectionVisible(id, staff))).toEqual(['account', 'password', 'tokens']);
    expect(profileSectionVisible('recover', { staff: false, superuser: true })).toBe(false);
  });
  it('refuses an unknown or missing section', () => {
    expect(profileSectionVisible('nope', user)).toBe(false);
    expect(profileSectionVisible(undefined, user)).toBe(false);
  });
  it('puts each section under /settings/profile', () => {
    expect(profileSectionPath('tokens')).toBe('/settings/profile/tokens');
  });
});
