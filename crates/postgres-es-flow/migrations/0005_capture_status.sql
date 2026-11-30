-- Decode exactly the NUL-terminated arguments that CREATE TRIGGER stores.
CREATE FUNCTION flow_capture_status(p_rel regclass)
RETURNS TABLE(enabled "char", options text[], truncate_trigger boolean, registered boolean)
LANGUAGE plpgsql STABLE SET search_path FROM CURRENT AS $$
DECLARE
    v_registered boolean := false;
BEGIN
    IF to_regclass('flow_capture_tables') IS NOT NULL THEN
        SELECT EXISTS (SELECT 1 FROM flow_capture_tables r
                       JOIN pg_class c ON c.oid = p_rel
                       JOIN pg_namespace n ON n.oid = c.relnamespace
                      WHERE r.events_table = format('%I.%I', n.nspname, c.relname))
          INTO v_registered;
    END IF;
    RETURN QUERY
    SELECT t.tgenabled,
           CASE WHEN t.oid IS NULL THEN NULL ELSE ARRAY(
             SELECT convert_from(substring(t.tgargs FROM starts.pos + 1 FOR ends.pos - starts.pos),
                                 current_setting('server_encoding'))
               FROM (SELECT pos, lag(pos, 1, -1) OVER (ORDER BY pos) + 1 AS pos_start
                       FROM generate_series(0, length(t.tgargs) - 1) pos
                      WHERE get_byte(t.tgargs, pos) = 0) ends
               CROSS JOIN LATERAL (SELECT ends.pos_start AS pos) starts
              ORDER BY ends.pos
           ) END,
           EXISTS (SELECT 1 FROM pg_trigger x
                    WHERE x.tgrelid = p_rel AND x.tgname = 'flow_log_truncate'
                      AND NOT x.tgisinternal AND x.tgtype = 32
                      AND x.tgfoid = to_regprocedure('flow_log_truncate()')
                      AND x.tgenabled IN ('O', 'A')),
           v_registered
      FROM (SELECT 1) seed
      LEFT JOIN pg_trigger t ON t.tgrelid = p_rel AND t.tgname = 'flow_log_capture'
       AND NOT t.tgisinternal AND t.tgtype = 5
       AND t.tgfoid = to_regprocedure('flow_log_capture()');
END
$$;
