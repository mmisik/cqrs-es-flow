-- Partition checkpoints participate in the ordinary restore/rebase protocol.
-- The generated physical name is private. All claims use the composite key.
ALTER TABLE flow_checkpoints
    ADD COLUMN partitions_ready boolean NOT NULL DEFAULT false,
    ADD COLUMN projection_name text,
    ADD COLUMN projection_generation bigint,
    ADD COLUMN partition_id integer,
    ADD UNIQUE (name, generation),
    ADD UNIQUE (projection_name, projection_generation, partition_id),
    ADD FOREIGN KEY (projection_name, projection_generation)
        REFERENCES flow_checkpoints (name, generation) MATCH FULL,
    ADD CONSTRAINT flow_partition_key CHECK (
        (projection_name IS NULL AND partition_id IS NULL) OR
        (projection_name IS NOT NULL AND partition_id IS NOT NULL
         AND partition_id BETWEEN 0 AND 1023 AND partition_count IS NULL)
    );

ALTER TABLE flow_view_rows
    ADD COLUMN projection_generation bigint,
    ADD COLUMN partition_id integer,
    ADD CONSTRAINT flow_partition_owner CHECK (
        (projection_generation IS NULL AND partition_id IS NULL) OR
        (projection_generation IS NOT NULL AND partition_id IS NOT NULL
         AND projection_generation > 0 AND partition_id BETWEEN 0 AND 1023)
    );

-- The existing verifier role has no checkpoint access. Expose only schema
-- health per count, never subscription names, cursors or handler errors.
CREATE VIEW flow_partition_health AS
SELECT c.partition_count, bool_and(c.partitions_ready AND
       (SELECT count(*) FROM flow_checkpoints p
         WHERE p.projection_name = c.name AND p.projection_generation = c.generation
           AND p.partition_id < c.partition_count) = c.partition_count) AS complete
  FROM flow_checkpoints c WHERE c.partition_count > 1
 GROUP BY c.partition_count;
GRANT SELECT ON flow_partition_health TO PUBLIC;
