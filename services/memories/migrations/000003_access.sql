-- The request coordinator supplies fresh identity results before opening this
-- transaction. An absent scope denies every read, including map aggregation.
CREATE FUNCTION app.live_subject(subject uuid) RETURNS boolean LANGUAGE sql STABLE PARALLEL SAFE AS $$
 SELECT coalesce(nullif(current_setting('app.readable_owners',true),''),'[]')::jsonb ? subject::text;
$$;
-- One policy evaluator for real reads and hypothetical owner-only previews.
CREATE FUNCTION app.can_view_policy(p_viewer uuid, p_owner uuid, p_state text, p_category uuid, p_groups uuid[] DEFAULT NULL)
RETURNS boolean LANGUAGE sql STABLE PARALLEL SAFE AS $$
SELECT p_state IN ('DRAFT','PUBLISHED')
 AND app.live_subject(p_owner) AND app.live_subject(p_viewer)
 AND EXISTS(SELECT 1 FROM app.subjects u WHERE u.id=p_owner AND u.state='ACTIVE')
 AND EXISTS(SELECT 1 FROM app.subjects u WHERE u.id=p_viewer AND u.state='ACTIVE')
 AND (p_owner=p_viewer OR (p_state='PUBLISHED'
 AND NOT EXISTS(SELECT 1 FROM app.user_blocks b WHERE (b.blocker_id=p_viewer AND b.blocked_id=p_owner) OR (b.blocker_id=p_owner AND b.blocked_id=p_viewer))
 AND EXISTS(SELECT 1 FROM app.friendships f WHERE f.user_low_id=least(p_viewer,p_owner) AND f.user_high_id=greatest(p_viewer,p_owner) AND f.state='ACCEPTED')
 AND EXISTS(SELECT 1 FROM app.access_categories c
  JOIN app.audience_group_members gm ON gm.owner_id=c.owner_id
  JOIN app.audience_groups ag ON ag.id=gm.group_id AND ag.owner_id=c.owner_id
  WHERE c.id=p_category AND c.owner_id=p_owner AND NOT c.is_private_system AND gm.member_user_id=p_viewer
  AND (CASE WHEN p_groups IS NULL THEN EXISTS(SELECT 1 FROM app.category_group_grants g WHERE g.owner_id=c.owner_id AND g.category_id=c.id AND g.group_id=gm.group_id)
       ELSE gm.group_id=ANY(p_groups) END))));
$$;
CREATE FUNCTION app.can_view_memory(viewer uuid,m app.memories) RETURNS boolean LANGUAGE sql STABLE PARALLEL SAFE AS $$
 SELECT app.can_view_policy(viewer,m.owner_id,m.state,m.access_category_id);
$$;
