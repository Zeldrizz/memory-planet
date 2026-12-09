CREATE INDEX workflows_claim_window_idx
    ON app.workflows (runtime.owner_bucket(owner_id), available_at, id)
    WHERE NOT cleanup_complete
      AND phase IN (
          'SNAPSHOT', 'ESTIMATE', 'RESERVE', 'EXPORT', 'RETAIN', 'CLEANUP',
          'IMPORT_RESERVE', 'IMPORT_UPLOAD', 'IMPORT_WAIT',
          'IMPORT_VALIDATE', 'IMPORT_APPLY', 'IMPORT_RETAIN'
      );

CREATE INDEX workflows_expiry_window_idx
    ON app.workflows (runtime.owner_bucket(owner_id), expires_at, id)
    WHERE NOT closed OR reports_retained;
