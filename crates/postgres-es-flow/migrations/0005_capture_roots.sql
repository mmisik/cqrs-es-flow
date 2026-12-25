-- A partitioned parent already reads all its children. Cloned triggers
-- can be non-internal, causing redundant probes and permission failures
-- for roles granted SELECT only on the parent. Keep explicit registrations
-- and independent capture triggers, including disabled ones.
CREATE OR REPLACE FUNCTION flow_captured_tables() RETURNS SETOF regclass
    LANGUAGE sql
    STABLE
    SET search_path FROM CURRENT
AS
$$
SELECT DISTINCT rel
  FROM (SELECT to_regclass(r.events_table) AS rel
          FROM flow_capture_tables r
        UNION ALL
        SELECT t.tgrelid::regclass
          FROM pg_catalog.pg_trigger t
         WHERE t.tgfoid = 'flow_log_capture()'::regprocedure
           AND NOT t.tgisinternal AND t.tgparentid = 0) AS all_tables
 WHERE rel IS NOT NULL
$$;
