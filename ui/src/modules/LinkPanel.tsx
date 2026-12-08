import { Navigate, useParams } from 'react-router-dom';
import type { ConsoleLinkView } from '../api/types';
import { linkFor } from '../nav/consoleLinks';

/** A module's console link shown inside the console: its page in a frame filling the content area,
 *  the sidebar kept. `links` are the ones this session may see;
 *  any other `/link/<module>/<id>` goes to `landing`. */
export default function LinkPanel({ links, landing }: { links: ConsoleLinkView[]; landing: string }) {
  const { module, id } = useParams();
  const link = linkFor(links, module, id);
  if (!link) return <Navigate to={landing} replace />;
  return (
    <div className="link-panel">
      <div className="link-panel-head">
        <h2>{link.label}</h2>
      </div>
      <iframe className="link-panel-frame" src={link.href} title={link.label} />
    </div>
  );
}
