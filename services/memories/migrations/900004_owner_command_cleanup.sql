-- Account deletion checks only unresolved authored commands, not retained receipts.
CREATE INDEX owner_commands_actor_pending ON app.owner_commands(actor_id,id)
    WHERE state='ACCEPTED';
