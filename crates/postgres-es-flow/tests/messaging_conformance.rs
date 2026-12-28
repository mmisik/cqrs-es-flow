//! Run core recovery contracts on an isolated, migrated PostgreSQL database.
use cqrs_es_flow::{
    conformance::messaging::{CommandFixture, commands},
    messaging::BoxError,
};
use postgres_es_flow::messaging::{Commands, migrate_commands};
use sqlx::PgPool;
use std::time::Duration;

struct Fixture(PgPool, Commands);
impl CommandFixture for Fixture {
    type Store = Commands;
    async fn reset(&mut self) -> Result<(), BoxError> {
        sqlx::query("TRUNCATE flow_command_violations,flow_command_inbox")
            .execute(&self.0)
            .await?;
        Ok(())
    }
    fn store(&self) -> &Self::Store {
        &self.1
    }
    async fn advance(&self, by: Duration) -> Result<(), BoxError> {
        sqlx::query("UPDATE flow_command_inbox SET lease_expires_at=lease_expires_at-make_interval(secs=>$1),next_attempt_at=next_attempt_at-make_interval(secs=>$1)")
            .bind(by.as_secs_f64()).execute(&self.0).await?;
        Ok(())
    }
    async fn conflicts(&self) -> Result<usize, BoxError> {
        Ok(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM flow_command_violations")
                .fetch_one(&self.0)
                .await?
                .try_into()?,
        )
    }
}
#[sqlx::test(migrations = false)]
async fn command_contracts(pool: PgPool) -> Result<(), BoxError> {
    migrate_commands(&pool).await?;
    let store = Commands::new(pool.clone()).await?;
    commands(&mut Fixture(pool, store)).await;
    Ok(())
}
