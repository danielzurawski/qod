import { useEffect, useState } from 'react';
import { CheckIcon, CopyIcon } from './Icons';

/** How long the check mark replaces the copy icon after a copy. */
const COPIED_MS = 1500;

/** An icon-only button that copies `text` and shows a check mark for a moment. `label` names what
 *  it copies for screen readers (`Copy token`); `className` places it (`snip-copy`). */
export default function CopyButton({ text, label, className }: { text: string; label: string; className?: string }) {
  const [copied, setCopied] = useState(false);
  useEffect(() => {
    if (!copied) return;
    const t = setTimeout(() => setCopied(false), COPIED_MS);
    return () => clearTimeout(t);
  }, [copied]);

  async function copy() {
    try {
      await navigator.clipboard.writeText(text);
      setCopied(true);
    } catch {
      // Clipboard can be unavailable (http origin); the text stays selectable.
    }
  }

  return (
    <button type="button" className={`icon-btn copy-icon-btn${className ? ` ${className}` : ''}`}
      title={copied ? 'Copied' : 'Copy'} aria-label={copied ? 'Copied' : label}
      onClick={() => { void copy(); }}>
      {copied ? <CheckIcon /> : <CopyIcon />}
    </button>
  );
}
