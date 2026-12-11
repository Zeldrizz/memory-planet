-- An object DELETE receipt alone does not prove multipart uploads were aborted.
-- Account cleanup records its own observation after abort + no-writer claim +
-- object absence, including blobs already deleted by normal garbage collection.
CREATE TABLE app.account_deletion_objects (
    workflow_id uuid NOT NULL REFERENCES app.account_deletions(workflow_id),
    blob_id uuid NOT NULL REFERENCES app.blob_objects(id),
    confirmed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY(workflow_id,blob_id)
);
