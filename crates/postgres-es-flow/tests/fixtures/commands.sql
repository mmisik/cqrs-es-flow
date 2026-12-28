-- Synthetic rows with independent transport ids and stable compatibility hashes.
INSERT INTO my_inbox(message_id,logical_message_id,message_type,schema_version,subject,payload_hash,command_hash,business_idempotency_key,source_service,ordering_key,correlation_id,state,attempts,delivery_count,lease_owner,lease_expires_at,last_safe_error_code,result_subject,result_logical_id,result_envelope,completed_at,result_published_at,next_attempt_at,poisoned)
SELECT id,id,'Provision',1,'request',decode(repeat('01',32),'hex'),decode(repeat('02',32),'hex'),id::text,'client','lock',id,
 CASE WHEN n<=5 THEN 'running' WHEN n=6 THEN 'received' ELSE (ARRAY['completed','rejected','expired','failed'])[n-6] END,
 CASE WHEN n=5 THEN 0 ELSE 1 END,7,
 CASE WHEN n IN (1,2) THEN id END,CASE WHEN n=1 THEN now()+interval '1 day' WHEN n=2 THEN now()-interval '1 day' END,
 CASE WHEN n=3 THEN 'down' END,'reply',CASE WHEN n>6 THEN id END,
 CASE WHEN n>6 THEN '{"ok":true}'::jsonb END,CASE WHEN n>6 THEN now() END,
 CASE WHEN n=7 THEN now() END,CASE WHEN n=4 THEN now()+interval '1 day' END,n=3
FROM (SELECT n,md5(n::text)::uuid id FROM generate_series(1,10) n) f;
