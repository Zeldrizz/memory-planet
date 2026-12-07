import { t } from '../../i18n/locale';
import { useEffect, useState, type FormEvent } from 'react';
import { ArrowRight } from 'lucide-react';
import { api, directory, errorMessage, type LibraryNode, type Operation } from '../../api/client';
import type { Friend, Props, Common } from './settingsTypes';
import { Person } from './Person';
import { AlbumSharing } from './AlbumSharing';

export type OrganizationKind = 'audience-groups' | 'access-categories' | 'tags' | 'collections';
const resourceKinds = {
  'audience-groups': 'group',
  'access-categories': 'category',
  tags: 'tag',
  collections: 'collection',
};
export function Organization(props: Common & Pick<Props, 'onBrowse'> & { kind: OrganizationKind }) {
  const { report, isDirty } = props;
  const [items, setItems] = useState<LibraryNode[]>([]);
  const [selectedID, setSelectedID] = useState('');
  const [groups, setGroups] = useState<LibraryNode[]>([]);
  // Server-assigned identity is independent of the editor's lifetime. Only an
  // explicit selection or deletion resets the uncontrolled form fields.
  const [formGeneration, setFormGeneration] = useState(0);
  const select = (id: string) => {
    if (id === selectedID || !props.beforeLeave()) {
      return;
    }
    setSelectedID(id);
    setFormGeneration((value) => value + 1);
  };
  const [friends, setFriends] = useState<Friend[]>([]);
  const [friendsLoaded, setFriendsLoaded] = useState(false);
  const [members, setMembers] = useState<Friend[]>([]);
  const [grants, setGrants] = useState<string[]>([]);
  const [preview, setPreview] = useState<Friend[] | null>(null);
  const selected = items.find((item) => item.id === selectedID);
  const version = selected
    ? { kind: resourceKinds[props.kind], id: selected.id, value: selected.version }
    : undefined;
  useEffect(() => {
    const abort = new AbortController();
    void directory<LibraryNode>('/' + props.kind, { signal: abort.signal })
      .then((value) => {
        if (abort.signal.aborted) {
          return;
        }
        setItems(value.items);
        const item = value.items.find((item) => item.id === selectedID);
        if (!isDirty('grants')) {
          setGrants(item?.group_ids ?? []);
        }
      })
      .catch((error) => {
        if (!abort.signal.aborted) {
          report(errorMessage(error));
        }
      });
    return () => abort.abort();
  }, [props.kind, props.revision, selectedID, isDirty, report]);
  useEffect(() => {
    const abort = new AbortController();
    void Promise.all([
      directory<LibraryNode>('/audience-groups', { signal: abort.signal }),
      directory<Friend>('/friends', { signal: abort.signal }),
    ])
      .then(([g, f]) => {
        if (abort.signal.aborted) {
          return;
        }
        setGroups(g.items);
        setFriends(f.items);
        setFriendsLoaded(true);
      })
      .catch((error) => {
        if (!abort.signal.aborted) {
          report(errorMessage(error));
        }
      });
    return () => abort.abort();
  }, [props.revision, report]);
  useEffect(() => {
    setMembers([]);
    setPreview(null);
    if (props.kind !== 'audience-groups' || !selectedID) {
      return;
    }
    const abort = new AbortController();
    void directory<Friend>('/audience-groups/' + selectedID + '/members', { signal: abort.signal })
      .then((value) => {
        if (!abort.signal.aborted) {
          setMembers(value.items);
        }
      })
      .catch((error) => {
        if (!abort.signal.aborted) {
          report(errorMessage(error));
        }
      });
    return () => abort.abort();
  }, [selectedID, props.kind, props.revision, report]);
  const save = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    const data = new FormData(event.currentTarget);
    const body = {
      [props.kind === 'collections' ? 'title' : 'name']: data.get('name'),
      ...(props.kind === 'tags' ? {} : { description: data.get('description') ?? '' }),
      ...(props.kind === 'collections'
        ? {
            collaborative: false,
            members: JSON.parse(String(data.get('members') ?? '[]')) as NonNullable<
              LibraryNode['members']
            >,
            share_with_friends: data.get('audience') === 'friends',
            category_id: String(data.get('audience') ?? '').startsWith('category:')
              ? String(data.get('audience')).slice(9)
              : '',
          }
        : {}),
    };
    void props.run(async (_isUnchanged, isSameView) => {
      const result = await api<LibraryNode | Operation>(
        '/' + props.kind + (selected ? '/' + selected.id : ''),
        {
          method: selected ? 'PATCH' : 'POST',
          body,
          version,
        },
      );
      const item =
        'operation_id' in result
          ? await api<LibraryNode>('/' + props.kind + '/' + result.id)
          : result;
      if (isSameView()) {
        // Accept identity/version even when the user kept typing during POST.
        // The form keeps its DOM draft and the next save updates this record.
        setItems((old) => [...old.filter((value) => value.id !== item.id), item]);
        setSelectedID(item.id);
      }
      return result;
    }, 'organization');
  };
  const remove = () => {
    if (
      !selected ||
      selected.is_private_system ||
      !window.confirm(t('Удалить «') + selected.name + '»?')
    ) {
      return;
    }
    void props.run(async (isCurrent) => {
      const result = await api(
        '/' +
          props.kind +
          '/' +
          selected.id +
          (props.kind === 'access-categories' ? '/deletion' : ''),
        {
          method: props.kind === 'access-categories' ? 'POST' : 'DELETE',
          body:
            props.kind === 'access-categories'
              ? { move_to_category_id: items.find((item) => item.is_private_system)?.id }
              : undefined,
          version,
        },
      );
      if (isCurrent()) {
        setSelectedID('');
        setFormGeneration((value) => value + 1);
      }
      return result;
    });
  };
  const showPreview = async () => {
    if (!selected) {
      return;
    }
    try {
      const result = await directory<Friend>(
        '/access-categories/' + selected.id + '/audience-preview',
        { method: 'POST', body: { proposed_group_ids: grants } },
      );
      setPreview(result.items);
    } catch (error) {
      report(errorMessage(error));
    }
  };
  return (
    <>
      <p className="muted">
        {props.kind === 'access-categories'
          ? t(
              'Создайте категорию, например «Поездки», и выберите группы друзей, которые её увидят. Затем выбирайте эту категорию при сохранении воспоминаний.',
            )
          : props.kind === 'audience-groups'
            ? t(
                'Объедините друзей, например в группы «Семья» и «Близкие». Так можно делиться воспоминаниями со всей группой сразу.',
              )
            : props.kind === 'collections'
              ? t(
                  'Соберите воспоминания в альбом и выберите, кто сможет его смотреть. Доступ распространяется на все опубликованные записи альбома.',
                )
              : t('Теги помогают находить воспоминания по теме.')}
      </p>
      <div className="organization-list">
        <button className={!selectedID ? 'active' : ''} onClick={() => select('')}>
          {t('+ Создать')}
        </button>
        {items.map((item) => (
          <button
            className={selectedID === item.id ? 'active' : ''}
            key={item.id}
            onClick={() => select(item.id)}
          >
            {item.name}
            {item.is_private_system ? t(' · только я') : ''}
          </button>
        ))}
      </div>
      <form
        className="settings-form"
        data-dirty-scope="organization"
        key={formGeneration}
        onSubmit={save}
      >
        <label>
          {t('Название')}
          <input
            name="name"
            defaultValue={selected?.name ?? ''}
            required
            maxLength={props.kind === 'collections' ? 200 : 100}
          />
        </label>
        {props.kind !== 'tags' && (
          <label>
            {t('Описание')}
            <textarea
              name="description"
              defaultValue={selected?.description ?? ''}
              rows={2}
              maxLength={2000}
            />
          </label>
        )}
        {props.kind === 'collections' && <AlbumSharing album={selected} friends={friends} />}
        <div className="inline-actions">
          <button
            className="secondary-button"
            disabled={
              props.busy ||
              (props.kind === 'collections' && !!selected?.share_with_friends && !friendsLoaded)
            }
          >
            {selected ? t('Сохранить изменения') : t('Создать')}
          </button>
          {selected && !selected.is_private_system && (
            <button type="button" className="text-button danger" onClick={remove}>
              {t('Удалить')}
            </button>
          )}
        </div>
        {props.kind === 'access-categories' && selected && !selected.is_private_system && (
          <small className="muted">
            {t('При удалении все записи этой категории переходят в «Личное».')}
          </small>
        )}
      </form>
      {selected && props.onBrowse && (props.kind === 'collections' || props.kind === 'tags') && (
        <button
          className="secondary-button"
          onClick={() =>
            props.onBrowse?.(
              { [props.kind === 'collections' ? 'collection' : 'tag']: selected.id },
              selected.name,
            )
          }
        >
          {t('Открыть воспоминания')}
          <ArrowRight size={16} />
        </button>
      )}
      {selected && props.kind === 'audience-groups' && (
        <>
          <h3>{t('Участники группы')}</h3>
          {!friends.length && <p className="muted">{t('Сначала пригласите человека в друзья.')}</p>}
          {friends.map((person) => {
            const included = members.some((item) => item.user_id === person.user_id);
            return (
              <label className="check-row" key={person.user_id}>
                <input
                  type="checkbox"
                  checked={included}
                  disabled={props.busy}
                  onChange={() =>
                    void props.run(() =>
                      api('/audience-groups/' + selected.id + '/members/' + person.user_id, {
                        method: included ? 'DELETE' : 'PUT',
                        version,
                      }),
                    )
                  }
                />
                <Person person={person} />
              </label>
            );
          })}
        </>
      )}
      {selected && props.kind === 'access-categories' && !selected.is_private_system && (
        <>
          <h3>{t('Кто сможет смотреть')}</h3>
          {groups.map((group) => (
            <label className="check-row" key={group.id}>
              <input
                type="checkbox"
                checked={grants.includes(group.id)}
                onChange={(e) => {
                  props.markDirty();
                  setGrants((old) =>
                    e.target.checked ? [...old, group.id] : old.filter((id) => id !== group.id),
                  );
                  setPreview(null);
                }}
              />
              <span>{group.name}</span>
            </label>
          ))}
          {!groups.length && (
            <p className="muted">{t('Создайте группу людей, чтобы поделиться этой категорией.')}</p>
          )}
          <div className="inline-actions">
            <button className="secondary-button" onClick={() => void showPreview()}>
              {t('Показать список людей')}
            </button>
            <button
              className="secondary-button"
              disabled={props.busy}
              onClick={() => {
                if (
                  window.confirm(
                    t(
                      'Применить выбранную аудиторию ко всем опубликованным воспоминаниям категории?',
                    ),
                  )
                ) {
                  void props.run(
                    () =>
                      api('/access-categories/' + selected.id + '/grants', {
                        method: 'PUT',
                        body: { group_ids: grants },
                        version,
                      }),
                    'grants',
                  );
                }
              }}
            >
              {t('Сохранить доступ')}
            </button>
          </div>
          {preview && (
            <div className="audience-preview">
              <strong>
                {t('В списке доступа: ')}
                {preview.length}
              </strong>
              {preview.map((person) => (
                <p key={person.user_id}>
                  {person.display_name} · @{person.handle}
                </p>
              ))}
              {!preview.length && <p>{t('Только вы.')}</p>}
            </div>
          )}
        </>
      )}
    </>
  );
}
