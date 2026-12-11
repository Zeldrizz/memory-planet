-- The owner can open a trashed memory. Album grants apply only to live entries.
CREATE OR REPLACE FUNCTION app.can_view_memory(viewer uuid, m app.memories)
RETURNS boolean LANGUAGE sql STABLE PARALLEL SAFE AS $$
    SELECT (m.owner_id=viewer AND app.can_view_policy(viewer,m.owner_id,
            CASE WHEN m.state='TRASHED' THEN 'DRAFT' ELSE m.state END,m.access_category_id))
        OR (m.state IN ('DRAFT','PUBLISHED') AND app.live_subject(m.owner_id)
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
