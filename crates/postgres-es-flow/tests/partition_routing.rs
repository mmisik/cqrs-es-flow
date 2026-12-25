//! Public routing vectors in order of counts 1, 3, 4 and 16.
#![allow(clippy::unwrap_used)]
use postgres_es_flow::partition_v1;
use sha2::{Digest, Sha256};
use sqlx::PgPool;

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn routing_vectors_survive_reconnect(pool: PgPool) {
    let cases: Vec<(String, String, String, [i32; 4])> =
        serde_json::from_str(include_str!("routing-v1.json")).unwrap();
    for _ in 0..2 {
        let mut conn = pool.acquire().await.unwrap();
        for (kind, id, digest, expected) in &cases {
            let mut hash = Sha256::new();
            for s in [kind, id] {
                hash.update((s.len() as u32).to_be_bytes());
                hash.update(s.as_bytes());
            }
            assert_eq!(format!("{:x}", hash.finalize()), *digest);
            for (count, want) in [1, 3, 4, 16].into_iter().zip(*expected) {
                assert_eq!(partition_v1(kind, id, count).unwrap(), want);
                let actual: i32 = sqlx::query_scalar("SELECT flow_partition_v1($1,$2,$3)")
                    .bind(kind)
                    .bind(id)
                    .bind(count)
                    .fetch_one(&mut *conn)
                    .await
                    .unwrap();
                assert_eq!(actual, want);
            }
        }
        conn.close().await.unwrap();
    }
    for count in [-1, 0, 1025] {
        assert!(partition_v1("a", "b", count).is_err());
        assert!(
            sqlx::query("SELECT flow_partition_v1('a','b',$1)")
                .bind(count)
                .execute(&pool)
                .await
                .is_err()
        );
    }
}
