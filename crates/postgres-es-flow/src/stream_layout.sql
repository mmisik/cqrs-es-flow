WITH root AS (
    SELECT c.* FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
    WHERE n.nspname=coalesce($1,current_schema()) AND c.relname=$2
), leaves AS (
    SELECT c.*, count(*) OVER () AS total
    FROM root r JOIN pg_inherits i ON i.inhparent=r.oid
    JOIN pg_class c ON c.oid=i.inhrelid
    -- inhdetachpending first appeared in PostgreSQL 14.
    WHERE NOT coalesce((to_jsonb(i)->>'inhdetachpending')::boolean,false)
)
SELECT NOT r.relispartition AND CASE WHEN r.relkind='r' THEN true ELSE
    pg_get_partkeydef(r.oid)='HASH (aggregate_type, aggregate_id)'
    AND EXISTS (
        SELECT FROM pg_constraint k WHERE k.conrelid=r.oid AND k.contype='p'
        AND NOT k.condeferrable AND k.convalidated
        AND ARRAY(SELECT a.attname::text FROM unnest(k.conkey) WITH ORDINALITY AS u(num,ord)
                  JOIN pg_attribute a ON a.attrelid=r.oid AND a.attnum=u.num ORDER BY ord)
            = CASE WHEN $3 THEN ARRAY['aggregate_type','aggregate_id','sequence']
                   ELSE ARRAY['aggregate_type','aggregate_id'] END
    )
    AND EXISTS (SELECT FROM leaves)
    -- If the optional guard is present, all five triggers must be live.
    AND NOT EXISTS (
        SELECT FROM pg_trigger t WHERE t.tgrelid=r.oid
          AND t.tgname ~ '^flow_snap_(lock_ins|guard_(ins|upd|del|trunc))_[0-9a-f]{16}$'
        GROUP BY right(t.tgname,16)
        HAVING count(*)<>5 OR NOT bool_and(t.tgenabled IN ('O','A'))
    )
    AND NOT EXISTS (
        SELECT FROM leaves l
        WHERE l.relkind <> 'r' OR NOT l.relispartition OR l.relowner <> r.relowner
           OR l.relpersistence <> 'p' OR l.relrowsecurity
           OR pg_get_expr(l.relpartbound,l.oid) NOT LIKE
              format('FOR VALUES WITH (modulus %s, remainder %%',l.total)
           OR EXISTS (
               SELECT FROM aclexplode(l.relacl) g
               WHERE g.grantee <> l.relowner
                 AND g.privilege_type IN ('INSERT','UPDATE','DELETE','TRUNCATE','TRIGGER')
           )
           OR EXISTS (
               SELECT FROM pg_attribute a CROSS JOIN LATERAL aclexplode(a.attacl) g
               WHERE a.attrelid=l.oid AND g.grantee <> l.relowner
                 AND g.privilege_type IN ('INSERT','UPDATE')
           )
           OR EXISTS (
               SELECT FROM pg_trigger t WHERE t.tgrelid=r.oid AND (t.tgtype & 1)=1
               AND NOT t.tgisinternal AND (t.tgname IN ('flow_log_capture','flow_require_owner') OR t.tgname LIKE 'flow_snap_lock_ins_%')
               AND NOT EXISTS (
                   SELECT FROM pg_trigger child WHERE child.tgrelid=l.oid
                   AND child.tgparentid=t.oid AND child.tgenabled IN ('O','A')
                   AND child.tgfoid=t.tgfoid AND child.tgargs=t.tgargs AND child.tgtype=t.tgtype
               )
           )
    )
END FROM root r
