-- Keep the provider's opaque page token and acknowledge individual entries.
-- A new lease resumes the same immutable page after a worker interruption.
ALTER TABLE app.inventory_cursors
    ADD COLUMN pending_page jsonb,
    ADD COLUMN next_cursor text NOT NULL DEFAULT '',
    ADD COLUMN page_position integer NOT NULL DEFAULT 0,
    ADD CONSTRAINT inventory_page_progress_valid CHECK (
        (pending_page IS NULL AND next_cursor = '' AND page_position = 0)
        OR (
            pending_page IS NOT NULL
            AND jsonb_typeof(pending_page) = 'array'
            AND page_position BETWEEN 0 AND jsonb_array_length(pending_page)
            AND jsonb_array_length(pending_page) <= CASE kind WHEN 'OBJECTS' THEN 500 ELSE 200 END
        )
    ) NOT VALID;
