import { type Session } from '../../api/client';

export type Tab =
  | 'profile'
  | 'friends'
  | 'audience-groups'
  | 'access-categories'
  | 'tags'
  | 'collections'
  | 'storage'
  | 'audit';
export interface Friend {
  avatar?: string;
  id: string;
  user_id: string;
  handle: string;
  display_name: string;
  version: number;
}
export interface SessionInfo {
  id: string;
  current: boolean;
  created_at: string;
  last_seen_at: string;
}
export type LibrarySelection = { author?: string; collection?: string; tag?: string };
export interface Props {
  onBrowse?: (selection: LibrarySelection, label: string) => void;
  session: Session;
  onSession: (session: Session) => void;
  onClose: () => void;
  onChanged: () => void;
  onSignedOut: () => void;
  initialTab?: Tab;
  onLogout: () => void;
  onDirty: (dirty: boolean) => void;
}
export interface Common {
  run: (
    task: (isUnchanged: () => boolean, isSameView: () => boolean) => Promise<unknown>,
    commitScope?: string,
  ) => Promise<void>;
  busy: boolean;
  revision: number;
  report: (error: string) => void;
  markDirty: (scope?: string) => void;
  isDirty: (scope: string) => boolean;
  beforeLeave: () => boolean;
}
