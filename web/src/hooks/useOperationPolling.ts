import { useEffect, useRef } from 'react';
import { api, type Operation } from '../api/client';

const POLL_DELAY_MS = 2000;

// A new request starts only after the previous one settles. Changing the
// operation or leaving the screen cancels the request and ignores late replies.
export function useOperationPolling(
  operation: Operation | null,
  onUpdate: (operation: Operation) => void,
) {
  const update = useRef(onUpdate);
  update.current = onUpdate;
  const operationID = operation?.operation_id;
  const state = operation?.privacy_state;
  const owner = operation?.owner;

  useEffect(() => {
    if (!operationID || !owner || state === 'DURABLE') {
      return;
    }

    const abort = new AbortController();
    let timer: number;

    async function poll() {
      let complete = false;
      try {
        const result = await api<Operation>('/operations/' + operationID + '?owner=' + owner, {
          signal: abort.signal,
        });
        if (abort.signal.aborted) {
          return;
        }
        complete = result.privacy_state === 'DURABLE';
        update.current(result);
      } catch {
        // The mutation already took effect. A temporary read failure keeps
        // its pending status visible while the next poll retries confirmation.
      }
      if (!abort.signal.aborted && !complete) {
        timer = window.setTimeout(() => void poll(), POLL_DELAY_MS);
      }
    }

    timer = window.setTimeout(() => void poll(), POLL_DELAY_MS);
    return () => {
      abort.abort();
      window.clearTimeout(timer);
    };
  }, [operationID, owner, state]);
}
