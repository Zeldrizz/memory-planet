-- One immutable instruction per attachment generation. Delivery attempts use
-- the same ID, so a lifecycle race cannot create two independent cancels.
CREATE UNIQUE INDEX attachment_action_identity ON app.attachment_actions(asset_id,kind,fence);
