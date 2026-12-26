-- A move preserves this UUID even when the stream key and cursor change.
-- Retired generations can coexist with a returning copy of the same event.
ALTER TABLE flow_log ADD COLUMN event_id uuid NOT NULL DEFAULT gen_random_uuid();
