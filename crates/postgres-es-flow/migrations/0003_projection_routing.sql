-- NULL routing fields preserve ordinary checkpoints. The primary key also
-- serializes first registration against another configuration or ordered use.
ALTER TABLE flow_checkpoints
    ADD COLUMN partition_count integer,
    ADD COLUMN routing_version integer,
    ADD COLUMN generation bigint,
    ADD COLUMN source_type text,
    ADD COLUMN view_table text,
    ADD CONSTRAINT flow_projection_routing CHECK (
        num_nonnulls(partition_count, routing_version, generation, source_type, view_table) = 0
        OR (num_nonnulls(partition_count, routing_version, generation, source_type, view_table) = 5
            AND name <> '' AND name NOT LIKE 'flow.%'
            AND partition_count BETWEEN 1 AND 1024 AND routing_version = 1
            AND generation > 0 AND source_type <> '' AND view_table <> ''
            AND (partition_count = 1 OR (parked AND position = 0 AND tx = '0'::xid8)))
    );

-- Unsigned first 32 bits of SHA-256. int4send uses network byte order.
CREATE FUNCTION flow_partition_v1(kind text, id text, buckets integer)
RETURNS integer LANGUAGE plpgsql IMMUTABLE STRICT PARALLEL SAFE AS $$
DECLARE
    k bytea := convert_to(kind, 'UTF8');
    i bytea := convert_to(id, 'UTF8');
    d bytea;
BEGIN
    IF buckets NOT BETWEEN 1 AND 1024 THEN
        RAISE EXCEPTION 'invalid partition count' USING ERRCODE = '22023';
    END IF;
    d := sha256(int4send(length(k)) || k || int4send(length(i)) || i);
    RETURN ((get_byte(d,0)::bigint * 16777216 + get_byte(d,1) * 65536
             + get_byte(d,2) * 256 + get_byte(d,3)) % buckets)::integer;
END
$$;
