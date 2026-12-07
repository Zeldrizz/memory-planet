-- Existing albums start private; no previous data or account is removed.
ALTER TABLE app.collections
    ADD COLUMN share_with_friends boolean NOT NULL DEFAULT false,
    ADD COLUMN access_category_id uuid,
    ADD CONSTRAINT collection_access_category
        FOREIGN KEY (owner_id, access_category_id)
        REFERENCES app.access_categories (owner_id, id),
    ADD CONSTRAINT collection_one_audience
        CHECK (NOT share_with_friends OR access_category_id IS NULL);

CREATE INDEX collection_memory_audience ON app.collection_memories(memory_id, collection_id);
CREATE INDEX collection_access_category ON app.collections(access_category_id) WHERE access_category_id IS NOT NULL;

CREATE FUNCTION app.can_view_collection(viewer uuid, c app.collections, p_state text)
RETURNS boolean LANGUAGE sql STABLE PARALLEL SAFE AS $$
    SELECT app.can_view_policy(viewer, c.owner_id, p_state, c.access_category_id)
        OR (c.share_with_friends AND p_state = 'PUBLISHED'
            AND app.live_subject(c.owner_id) AND app.live_subject(viewer)
            AND EXISTS (SELECT 1 FROM app.subjects WHERE id = c.owner_id AND state = 'ACTIVE')
            AND EXISTS (SELECT 1 FROM app.subjects WHERE id = viewer AND state = 'ACTIVE')
            AND NOT EXISTS (
                SELECT 1 FROM app.user_blocks
                WHERE (blocker_id = viewer AND blocked_id = c.owner_id)
                    OR (blocker_id = c.owner_id AND blocked_id = viewer))
            AND EXISTS (
                SELECT 1 FROM app.friendships
                WHERE user_low_id = least(viewer, c.owner_id)
                    AND user_high_id = greatest(viewer, c.owner_id) AND state = 'ACCEPTED'));
$$;

-- Album membership supplies the audience. A per-memory category applies only
-- outside albums; it cannot hide one published item inside a shared album.
CREATE OR REPLACE FUNCTION app.can_view_memory(viewer uuid, m app.memories)
RETURNS boolean LANGUAGE sql STABLE PARALLEL SAFE AS $$
    SELECT (m.owner_id = viewer
            AND app.can_view_policy(viewer, m.owner_id, m.state, m.access_category_id))
        OR EXISTS (
            SELECT 1 FROM app.collection_memories cm
                JOIN app.collections c ON c.id = cm.collection_id AND c.owner_id = m.owner_id
            WHERE cm.memory_id = m.id AND app.can_view_collection(viewer, c, m.state))
        OR (NOT EXISTS (SELECT 1 FROM app.collection_memories WHERE memory_id = m.id)
            AND app.can_view_policy(viewer, m.owner_id, m.state, m.access_category_id));
$$;
