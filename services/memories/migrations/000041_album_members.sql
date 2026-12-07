-- Explicit, per-friend access. Legacy album audiences remain valid until edited.
CREATE TABLE app.collection_members (
    collection_id uuid NOT NULL REFERENCES app.collections(id) ON DELETE CASCADE,
    user_id uuid NOT NULL REFERENCES app.subjects(id),
    role text NOT NULL CHECK (role IN ('viewer', 'editor')),
    PRIMARY KEY (collection_id, user_id)
);
CREATE INDEX collection_members_by_user ON app.collection_members(user_id, collection_id);

CREATE OR REPLACE FUNCTION app.can_view_collection(viewer uuid, c app.collections, p_state text)
RETURNS boolean LANGUAGE sql STABLE PARALLEL SAFE AS $$
    SELECT app.can_view_policy(viewer,c.owner_id,p_state,c.access_category_id)
        OR (app.active_friends(viewer,c.owner_id) AND (
            (p_state='PUBLISHED' AND c.share_with_friends) OR EXISTS (
                SELECT 1 FROM app.collection_members member
                WHERE member.collection_id=c.id AND member.user_id=viewer
                    AND (p_state='PUBLISHED' OR (p_state IN ('DRAFT','TRASHED') AND member.role='editor')))));
$$;

CREATE OR REPLACE FUNCTION app.can_contribute_collection(viewer uuid, c app.collections)
RETURNS boolean LANGUAGE sql STABLE PARALLEL SAFE AS $$
    SELECT (c.owner_id=viewer AND app.live_subject(viewer))
        OR (app.active_friends(viewer,c.owner_id) AND (
            EXISTS (SELECT 1 FROM app.collection_members member
                WHERE member.collection_id=c.id AND member.user_id=viewer AND member.role='editor')
            OR (c.collaborative AND app.can_view_collection(viewer,c,'PUBLISHED'))));
$$;

CREATE OR REPLACE FUNCTION app.can_view_memory(viewer uuid, m app.memories)
RETURNS boolean LANGUAGE sql STABLE PARALLEL SAFE AS $$
    SELECT (m.owner_id=viewer AND app.can_view_policy(viewer,m.owner_id,m.state,m.access_category_id))
        OR (m.state IN ('DRAFT','PUBLISHED','TRASHED') AND app.live_subject(m.owner_id)
            AND EXISTS (SELECT 1 FROM app.subjects WHERE id=m.owner_id AND state='ACTIVE')
            AND NOT EXISTS (SELECT 1 FROM app.user_blocks
                WHERE (blocker_id=viewer AND blocked_id=m.owner_id)
                    OR (blocker_id=m.owner_id AND blocked_id=viewer))
            AND EXISTS (SELECT 1 FROM app.collection_memories cm
                JOIN app.collections c ON c.id=cm.collection_id
                WHERE cm.memory_id=m.id
                    AND (c.owner_id=m.owner_id OR app.active_friends(m.owner_id,c.owner_id))
                    AND ((m.state='PUBLISHED' AND app.can_view_collection(viewer,c,'PUBLISHED'))
                        OR (app.active_friends(viewer,c.owner_id) AND EXISTS (
                            SELECT 1 FROM app.collection_members member
                            WHERE member.collection_id=c.id AND member.user_id=viewer AND member.role='editor')))))
        OR (NOT EXISTS (SELECT 1 FROM app.collection_memories WHERE memory_id=m.id)
            AND app.can_view_policy(viewer,m.owner_id,m.state,m.access_category_id));
$$;

CREATE OR REPLACE FUNCTION app.can_edit_memory(viewer uuid, m app.memories)
RETURNS boolean LANGUAGE sql STABLE PARALLEL SAFE AS $$
    SELECT m.state IN ('DRAFT','PUBLISHED','TRASHED') AND app.can_view_memory(viewer,m)
        AND (m.owner_id=viewer OR EXISTS (
            SELECT 1 FROM app.collection_memories cm JOIN app.collections c ON c.id=cm.collection_id
            WHERE cm.memory_id=m.id AND app.can_contribute_collection(viewer,c)));
$$;
