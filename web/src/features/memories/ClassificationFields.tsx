import { useId, useRef, useState } from 'react';
import { Plus, X } from 'lucide-react';
import { t } from '../../i18n/locale';
import { api, errorMessage, type LibraryNode } from '../../api/client';

interface Props {
  kind: 'tags' | 'collections';
  viewerID?: string;
  nodes: LibraryNode[];
  selected: string[];
  onChange: (ids: string[]) => void;
  onPending: (pending: boolean) => void;
}
export function ClassificationFields({
  kind,
  nodes,
  selected,
  onChange,
  onPending,
  viewerID,
}: Props) {
  const [created, setCreated] = useState<LibraryNode[]>([]);
  const [input, setInput] = useState('');
  const [creating, setCreating] = useState(false);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');
  const request = useRef({ name: '', key: '' });
  const id = useId();
  const isTag = kind === 'tags';
  const label = (node: LibraryNode) =>
    node.name +
    (!isTag && viewerID && node.owner_id && node.owner_id !== viewerID && node.owner_name
      ? ' · ' + node.owner_name
      : '');
  const all = [...new Map([...nodes, ...created].map((node) => [node.id, node])).values()];
  const add = async () => {
    const name = isTag ? input.trim().replace(/^#+/, '').replace(/\s+/g, '_') : input.trim();
    if (!name || busy) {
      return;
    }
    const existing = all.find((node) => node.name.toLocaleLowerCase() === name.toLocaleLowerCase());
    if (existing) {
      onChange([...new Set([...selected, existing.id])]);
      setInput('');
      return;
    }
    if (request.current.name !== name) {
      request.current = { name, key: crypto.randomUUID() };
    }
    setBusy(true);
    onPending(true);
    setError('');
    try {
      const node = await api<LibraryNode>('/' + kind, {
        method: 'POST',
        key: request.current.key,
        body: isTag ? { name } : { title: name, description: '' },
      });
      setCreated((items) => [...items, node]);
      onChange([...new Set([...selected, node.id])]);
      setInput('');
      setCreating(false);
    } catch (failure) {
      setError(errorMessage(failure));
    } finally {
      setBusy(false);
      onPending(false);
    }
  };
  return (
    <fieldset className="classification-fields" disabled={busy}>
      <legend>{isTag ? t('Теги') : t('Альбомы')}</legend>
      <p className="field-explanation">
        {isTag
          ? t('Добавьте слово с # или без него. Например, #путешествие.')
          : t('Объедините воспоминания в альбом. Например, «Лето в Сеуле».')}
      </p>
      <div className="choice-chips selected-chips">
        {!isTag &&
          selected
            .filter((id) => !all.some((node) => node.id === id))
            .map((id) => (
              <button
                type="button"
                key={id}
                onClick={() => onChange(selected.filter((value) => value !== id))}
              >
                {t('Недоступный альбом')}
                <X size={15} />
              </button>
            ))}
        {all
          .filter((node) => selected.includes(node.id))
          .map((node) => (
            <button
              type="button"
              key={node.id}
              aria-label={t('Убрать ') + (isTag ? '#' : '') + node.name}
              onClick={() => onChange(selected.filter((id) => id !== node.id))}
            >
              {isTag ? '#' : ''}
              {label(node)}
              <X size={15} />
            </button>
          ))}
      </div>
      {!isTag && (
        <div className="album-picker">
          <label htmlFor={id + '-existing'} className="sr-only">
            {t('Добавить в альбом')}
          </label>
          <select
            id={id + '-existing'}
            value=""
            disabled={!all.some((node) => !selected.includes(node.id))}
            onChange={(event) => {
              if (event.target.value) {
                onChange([...selected, event.target.value]);
              }
            }}
          >
            <option value="">{t('Выбрать альбом')}</option>
            {all
              .filter((node) => !selected.includes(node.id))
              .map((node) => (
                <option key={node.id} value={node.id}>
                  {label(node)}
                </option>
              ))}
          </select>
          {!creating && (
            <button type="button" className="text-button" onClick={() => setCreating(true)}>
              <Plus size={16} />
              {t('Создать альбом')}
            </button>
          )}
        </div>
      )}
      {(isTag || creating) && (
        <>
          <label htmlFor={id}>{isTag ? t('Новый тег') : t('Название альбома')}</label>
          <div className="classification-input">
            <input
              id={id}
              value={input}
              maxLength={isTag ? 100 : 200}
              placeholder={isTag ? '#путешествие' : t('Название нового альбома')}
              onChange={(event) => setInput(event.target.value)}
              onKeyDown={(event) => {
                if (event.key === 'Enter' && !event.nativeEvent.isComposing) {
                  event.preventDefault();
                  void add();
                }
              }}
            />
            <button
              type="button"
              className="secondary-button"
              disabled={!input.trim()}
              onClick={() => void add()}
              aria-label={isTag ? t('Добавить тег') : t('Создать альбом')}
            >
              <Plus size={16} />
              {busy ? '…' : isTag ? t('Добавить') : t('Создать')}
            </button>
            {!isTag && (
              <button
                type="button"
                className="icon-button"
                aria-label={t('Отменить создание альбома')}
                onClick={() => {
                  setCreating(false);
                  setInput('');
                }}
              >
                <X size={18} />
              </button>
            )}
          </div>
        </>
      )}
      {isTag && all.some((node) => !selected.includes(node.id)) && (
        <div className="existing-classification">
          <div className="choice-chips">
            {all
              .filter((node) => !selected.includes(node.id))
              .map((node) => (
                <button
                  type="button"
                  key={node.id}
                  onClick={() => onChange([...selected, node.id])}
                >
                  #{label(node)}
                  <Plus size={14} />
                </button>
              ))}
          </div>
        </div>
      )}
      {error && (
        <p className="form-error" role="alert">
          {error}
        </p>
      )}
    </fieldset>
  );
}
