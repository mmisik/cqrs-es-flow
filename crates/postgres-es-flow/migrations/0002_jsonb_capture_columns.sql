-- Capture tables whose event columns are `jsonb`.
--
-- flow_json_to_jsonb(json) repairs NUL and lone-surrogate escapes that `json`
-- can hold but `jsonb` refuses. Services storing their event payload/metadata
-- as `jsonb` resolve the call sites in `flow_log_capture` and the backfill
-- against THIS overload: function resolution is static at plan time, so
-- without it `install_capture` fails on those tables with
-- `function flow_json_to_jsonb(jsonb) does not exist` before any row is
-- copied. `jsonb` already refuses NULs and lone surrogates on input, so the
-- lossy repair has nothing to do here: the value passes through unchanged.
CREATE OR REPLACE FUNCTION flow_json_to_jsonb(p_json jsonb) RETURNS jsonb
    LANGUAGE plpgsql
    SET search_path FROM CURRENT
AS
$$
BEGIN
    RETURN p_json;
END;
$$;
