-- Collaboration is opt-in. Existing albums retain their audience and remain read-only.
ALTER TABLE app.collections ADD COLUMN collaborative boolean NOT NULL DEFAULT false;
ALTER TABLE app.collection_memories
    DROP CONSTRAINT collection_memories_owner_id_collection_id_fkey,
    ADD CONSTRAINT collection_memory_album FOREIGN KEY (collection_id)
        REFERENCES app.collections(id) ON DELETE CASCADE;
CREATE INDEX collection_contributors ON app.collection_memories(owner_id,collection_id);
-- owner_id continues to identify the memory author. Files, quotas and account
-- deletion stay with that author, even when an album belongs to another person.

CREATE FUNCTION app.active_friends(one uuid, other uuid)
RETURNS boolean LANGUAGE sql STABLE PARALLEL SAFE AS $$
    SELECT app.live_subject(one) AND app.live_subject(other)
        AND EXISTS (SELECT 1 FROM app.subjects WHERE id=one AND state='ACTIVE')
        AND EXISTS (SELECT 1 FROM app.subjects WHERE id=other AND state='ACTIVE')
        AND NOT EXISTS (SELECT 1 FROM app.user_blocks
            WHERE (blocker_id=one AND blocked_id=other) OR (blocker_id=other AND blocked_id=one))
        AND EXISTS (SELECT 1 FROM app.friendships
            WHERE user_low_id=least(one,other) AND user_high_id=greatest(one,other) AND state='ACCEPTED');
$$;

CREATE OR REPLACE FUNCTION app.can_view_collection(viewer uuid, c app.collections, p_state text)
RETURNS boolean LANGUAGE sql STABLE PARALLEL SAFE AS $$
    SELECT app.can_view_policy(viewer,c.owner_id,p_state,c.access_category_id)
        OR (c.share_with_friends AND p_state='PUBLISHED' AND app.active_friends(viewer,c.owner_id));
$$;

CREATE FUNCTION app.can_contribute_collection(viewer uuid, c app.collections)
RETURNS boolean LANGUAGE sql STABLE PARALLEL SAFE AS $$
    SELECT app.can_view_collection(viewer,c,'PUBLISHED')
        AND (c.owner_id=viewer OR (c.collaborative AND app.active_friends(viewer,c.owner_id)));
$$;

CREATE OR REPLACE FUNCTION app.can_view_memory(viewer uuid, m app.memories)
RETURNS boolean LANGUAGE sql STABLE PARALLEL SAFE AS $$
    SELECT (m.owner_id=viewer AND app.can_view_policy(viewer,m.owner_id,m.state,m.access_category_id))
        OR (m.state='PUBLISHED' AND app.live_subject(m.owner_id)
            AND EXISTS (SELECT 1 FROM app.subjects WHERE id=m.owner_id AND state='ACTIVE')
            AND NOT EXISTS (SELECT 1 FROM app.user_blocks
                WHERE (blocker_id=viewer AND blocked_id=m.owner_id)
                    OR (blocker_id=m.owner_id AND blocked_id=viewer))
            AND EXISTS (SELECT 1 FROM app.collection_memories cm
                JOIN app.collections c ON c.id=cm.collection_id
                WHERE cm.memory_id=m.id AND app.can_view_collection(viewer,c,'PUBLISHED')
                    AND (c.owner_id=m.owner_id OR app.active_friends(m.owner_id,c.owner_id))))
        OR (NOT EXISTS (SELECT 1 FROM app.collection_memories WHERE memory_id=m.id)
            AND app.can_view_policy(viewer,m.owner_id,m.state,m.access_category_id));
$$;

CREATE FUNCTION app.can_edit_memory(viewer uuid, m app.memories)
RETURNS boolean LANGUAGE sql STABLE PARALLEL SAFE AS $$
    SELECT m.state IN ('DRAFT','PUBLISHED') AND app.can_view_memory(viewer,m)
        AND (m.owner_id=viewer OR (m.state='PUBLISHED' AND EXISTS (
            SELECT 1 FROM app.collection_memories cm JOIN app.collections c ON c.id=cm.collection_id
            WHERE cm.memory_id=m.id AND app.can_contribute_collection(viewer,c))));
$$;
