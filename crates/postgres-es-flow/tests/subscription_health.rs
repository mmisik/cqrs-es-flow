//! Worker observations from the PostgreSQL checkpoint and log.
use cqrs_es_flow::messaging::health::SubscriptionStatus;
use postgres_es_flow::messaging::subscription_health;
use sqlx::PgPool;

#[sqlx::test(migrations = false)]
async fn checkpoint_and_backlog_sample(
    pool: PgPool,
) -> Result<(), cqrs_es_flow::messaging::BoxError> {
    postgres_es_flow::migrate(&pool).await?;
    let names = ["new".to_owned(), "parked".to_owned(), "retry".to_owned()];
    let empty: Vec<SubscriptionStatus> = subscription_health(&pool, &names, 1).await?;
    assert_eq!(empty.len(), 3);
    assert!(
        empty
            .iter()
            .all(|s| s.backlog == 0 && s.oldest_pending_secs == 0.)
    );
    sqlx::query("INSERT INTO flow_checkpoints(name,parked,retry_at) VALUES ('parked',true,NULL),('retry',false,now()+interval '1 hour')").execute(&pool).await?;
    sqlx::query("INSERT INTO flow_log(aggregate_type,aggregate_id,sequence,event_type,event_version,payload,metadata,event_id,occurred_at)
        SELECT 'Channel','id',n,'Changed','1','{}','{}',gen_random_uuid(),now()-interval '10 seconds' FROM generate_series(1,2) n").execute(&pool).await?;
    let status = subscription_health(&pool, &names, 1).await?;
    assert!(
        status
            .iter()
            .all(|s| s.backlog == 1 && s.oldest_pending_secs >= 10.)
    );
    assert!(status[1].parked);
    assert!(status[2].in_backoff);
    sqlx::query("INSERT INTO flow_checkpoints(name,tx,position) SELECT 'new',tx,position FROM flow_log ORDER BY tx DESC,position DESC LIMIT 1").execute(&pool).await?;
    let advanced = subscription_health(&pool, &names, 10).await?;
    assert_ne!(advanced[0].cursor, status[0].cursor);
    assert_eq!(advanced[0].backlog, 0);
    assert_eq!(advanced[0].oldest_pending_secs, 0.);
    assert_eq!(advanced[1].backlog, 2);
    Ok(())
}
