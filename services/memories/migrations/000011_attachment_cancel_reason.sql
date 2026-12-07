ALTER TABLE app.attachment_actions ADD COLUMN reason text NOT NULL DEFAULT ''
    CHECK(reason IN ('','EXPIRED','REJECTED'));
ALTER TABLE app.attachment_actions ADD CONSTRAINT cancel_reason_kind
    CHECK(reason='' OR kind='CANCEL_UPLOAD');
