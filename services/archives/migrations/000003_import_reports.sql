-- A cancelled import keeps a minimal item report until its advertised expiry.
-- Neither ZIP contents nor original metadata are needed to render that report.
ALTER TABLE app.workflows ADD COLUMN reports_retained boolean NOT NULL DEFAULT false;
ALTER TABLE app.import_items ADD COLUMN payload_erased boolean NOT NULL DEFAULT false;
