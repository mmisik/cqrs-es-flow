-- Stable bounded owner diagnostics, in each supported ordering direction.
CREATE INDEX IF NOT EXISTS flow_sagas_diag_updated_asc ON flow_sagas (updated_at ASC, saga COLLATE "C" ASC, id ASC);
CREATE INDEX IF NOT EXISTS flow_sagas_diag_updated_desc ON flow_sagas (updated_at DESC, saga COLLATE "C" ASC, id ASC);
CREATE INDEX IF NOT EXISTS flow_sagas_diag_created_asc ON flow_sagas (created_at ASC, saga COLLATE "C" ASC, id ASC);
CREATE INDEX IF NOT EXISTS flow_sagas_diag_created_desc ON flow_sagas (created_at DESC, saga COLLATE "C" ASC, id ASC);
