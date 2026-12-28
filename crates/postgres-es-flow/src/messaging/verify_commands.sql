WITH required(t,col,typ) AS (VALUES
(1,'message_id','uuid'),
(1,'logical_message_id','uuid'),
(1,'message_type','text'),
(1,'schema_version','integer'),
(1,'subject','text'),
(1,'payload_hash','bytea'),
(1,'command_hash','bytea'),
(1,'business_idempotency_key','text'),
(1,'source_service','text'),
(1,'ordering_key','text'),
(1,'correlation_id','uuid'),
(1,'causation_id','uuid'),
(1,'state','text'),
(1,'attempts','integer'),
(1,'delivery_count','integer'),
(1,'lease_owner','uuid'),
(1,'lease_expires_at','timestamptz'),
(1,'last_safe_error_code','text'),
(1,'result_subject','text'),
(1,'result_logical_id','uuid'),
(1,'result_envelope','bytea'),
(1,'result_published_at','timestamptz'),
(1,'next_attempt_at','timestamptz'),
(1,'received_at','timestamptz'),
(1,'started_at','timestamptz'),
(1,'completed_at','timestamptz'),
(1,'updated_at','timestamptz'),
(1,'redrive_count','integer'),
(1,'poisoned','boolean'),
(2,'detected_at','timestamptz'),
(2,'violation_kind','text'),
(2,'message_id','uuid'),
(2,'message_type','text'),
(2,'subject','text'),
(2,'source_service','text'),
(2,'stored_payload_hash','bytea'),
(2,'observed_payload_hash','bytea'),
(2,'acknowledged','boolean'))
SELECT NOT EXISTS (
 SELECT FROM required r WHERE NOT EXISTS (
  SELECT FROM pg_attribute a WHERE a.attrelid=to_regclass(CASE r.t WHEN 1 THEN $1 ELSE $2 END)
  AND a.attname=r.col AND NOT a.attisdropped AND
  (a.atttypid=r.typ::regtype OR (r.col='result_envelope' AND a.atttypid='jsonb'::regtype))))
AND EXISTS (SELECT FROM pg_index WHERE indrelid=to_regclass($1) AND indisprimary AND indisvalid
 AND indnkeyatts=1 AND pg_get_indexdef(indexrelid,1,false)='message_id')
AND EXISTS (SELECT FROM pg_index WHERE indrelid=to_regclass($1) AND indisunique AND indisvalid AND indpred IS NULL
 AND indnkeyatts=2 AND pg_get_indexdef(indexrelid,1,false)='message_type'
 AND pg_get_indexdef(indexrelid,2,false)='business_idempotency_key')
