import { Avatar } from '../../components/Avatar';
import type { Friend } from './settingsTypes';

export function Person({ person }: { person: Friend }) {
  return (
    <span className="person">
      <Avatar value={person.avatar} />
      <span>
        <strong>{person.display_name}</strong>
        <small>@{person.handle}</small>
      </span>
    </span>
  );
}
