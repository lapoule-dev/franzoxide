//! The state of a group of workers in two tables, `<prefix>groups` and
//! `<prefix>group_members`, for the coordination of
//! [`franzoxide_backbone::coordination`]: every operation is a transaction
//! that locks the group row, loads the group, applies the change in memory
//! and writes back what changed.

use std::collections::BTreeMap;
use std::sync::Arc;

use franzoxide_backbone::coordination::{GroupMeta, MemberState};
use franzoxide_backbone::{
    CoordinatedGroupClient, GroupError, GroupResult, GroupSpec, GroupState, GroupStorage,
};
use sqlx::any::AnyRow;
use sqlx::{Any, Row, Transaction};

use crate::Shared;

fn retriable(e: sqlx::Error) -> GroupError {
    GroupError::Retriable(format!("state store: {e}"))
}

/// A member of a group whose state lives in a
/// [`SqlStateStore`](crate::SqlStateStore).
pub type SqlGroupClient = CoordinatedGroupClient<SqlGroupStorage>;

pub(crate) fn client(shared: Arc<Shared>, spec: &GroupSpec) -> SqlGroupClient {
    let initial_delay = shared.initial_rebalance_delay;
    let poll_interval = shared.poll_interval;
    CoordinatedGroupClient::new(
        SqlGroupStorage {
            shared,
            group_id: spec.group_id.clone(),
        },
        &spec.group_id,
        spec.session_timeout,
        spec.rebalance_timeout,
        initial_delay,
        poll_interval,
    )
}

/// The rows of one group.
pub struct SqlGroupStorage {
    shared: Arc<Shared>,
    group_id: String,
}

impl SqlGroupStorage {
    /// Creates the group row if needed.
    async fn ensure_group(&self) -> GroupResult<()> {
        let s = &self.shared.schema;
        let count = sqlx::query(&s.sql(&format!(
            "SELECT COUNT(*) FROM {} WHERE group_id = ?",
            s.groups
        )))
        .bind(self.group_id.clone())
        .fetch_one(&self.shared.pool)
        .await
        .and_then(|r| r.try_get::<i64, _>(0))
        .map_err(retriable)?;
        if count > 0 {
            return Ok(());
        }
        let g = GroupMeta::default();
        let inserted = sqlx::query(&s.sql(&format!(
            "INSERT INTO {} (group_id, generation, rebalancing, rebalance_started, \
             initial_round, leader, assigned_generation) VALUES (?, ?, ?, ?, ?, ?, ?)",
            s.groups
        )))
        .bind(self.group_id.clone())
        .bind(g.generation)
        .bind(g.rebalancing as i64)
        .bind(g.rebalance_started)
        .bind(g.initial as i64)
        .bind(g.leader)
        .bind(g.assigned_generation)
        .execute(&self.shared.pool)
        .await;
        if let Err(e) = inserted {
            // Another member created it meanwhile.
            tracing::debug!(group = %self.group_id, "group row not inserted: {e}");
        }
        Ok(())
    }

    /// Runs `f` on the group in a transaction that locks it, and writes
    /// back what `f` changed.
    async fn with_group<T, F>(&self, f: &F) -> GroupResult<T>
    where
        F: Fn(&mut GroupState) -> T + Send + Sync,
    {
        let s = &self.shared.schema;
        let mut tx = self.shared.pool.begin().await.map_err(retriable)?;
        let row = sqlx::query(&s.sql(&format!(
            "SELECT generation, rebalancing, rebalance_started, initial_round, leader, \
             assigned_generation FROM {} WHERE group_id = ?{}",
            s.groups,
            s.dialect.for_update()
        )))
        .bind(self.group_id.clone())
        .fetch_optional(&mut *tx)
        .await
        .map_err(retriable)?;
        let Some(row) = row else {
            drop(tx);
            self.ensure_group().await?;
            return Err(GroupError::Retriable("group created, retry".into()));
        };
        let group = GroupMeta {
            generation: row.try_get(0).map_err(retriable)?,
            rebalancing: row.try_get::<i64, _>(1).map_err(retriable)? != 0,
            rebalance_started: row.try_get(2).map_err(retriable)?,
            initial: row.try_get::<i64, _>(3).map_err(retriable)? != 0,
            leader: row.try_get(4).map_err(retriable)?,
            assigned_generation: row.try_get(5).map_err(retriable)?,
        };
        let rows = sqlx::query(&s.sql(&format!(
            "SELECT member_id, metadata, last_seen, in_generation, joining, assignment \
             FROM {} WHERE group_id = ?",
            s.members
        )))
        .bind(self.group_id.clone())
        .fetch_all(&mut *tx)
        .await
        .map_err(retriable)?;
        let members = rows
            .iter()
            .map(member)
            .collect::<Result<BTreeMap<_, _>, _>>()
            .map_err(retriable)?;
        let before = GroupState { group, members };
        let mut after = before.clone();
        let out = f(&mut after);
        self.write(&mut tx, &before, &after)
            .await
            .map_err(retriable)?;
        tx.commit().await.map_err(retriable)?;
        Ok(out)
    }

    async fn write(
        &self,
        tx: &mut Transaction<'static, Any>,
        before: &GroupState,
        after: &GroupState,
    ) -> Result<(), sqlx::Error> {
        let s = &self.shared.schema;
        if before.group != after.group {
            let g = &after.group;
            sqlx::query(&s.sql(&format!(
                "UPDATE {} SET generation = ?, rebalancing = ?, rebalance_started = ?, \
                 initial_round = ?, leader = ?, assigned_generation = ? WHERE group_id = ?",
                s.groups
            )))
            .bind(g.generation)
            .bind(g.rebalancing as i64)
            .bind(g.rebalance_started)
            .bind(g.initial as i64)
            .bind(g.leader.clone())
            .bind(g.assigned_generation)
            .bind(self.group_id.clone())
            .execute(&mut **tx)
            .await?;
        }
        for id in before.members.keys() {
            if !after.members.contains_key(id) {
                sqlx::query(&s.sql(&format!(
                    "DELETE FROM {} WHERE group_id = ? AND member_id = ?",
                    s.members
                )))
                .bind(self.group_id.clone())
                .bind(id.clone())
                .execute(&mut **tx)
                .await?;
            }
        }
        for (id, m) in &after.members {
            let query = match before.members.get(id) {
                Some(old) if old == m => continue,
                Some(_) => format!(
                    "UPDATE {} SET metadata = ?, last_seen = ?, in_generation = ?, joining = ?, \
                     assignment = ? WHERE group_id = ? AND member_id = ?",
                    s.members
                ),
                None => format!(
                    "INSERT INTO {} (metadata, last_seen, in_generation, joining, assignment, \
                     group_id, member_id) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    s.members
                ),
            };
            sqlx::query(&s.sql(&query))
                .bind(m.metadata.clone())
                .bind(m.last_seen)
                .bind(m.in_generation as i64)
                .bind(m.joining as i64)
                .bind(m.assignment.clone())
                .bind(self.group_id.clone())
                .bind(id.clone())
                .execute(&mut **tx)
                .await?;
        }
        Ok(())
    }
}

impl GroupStorage for SqlGroupStorage {
    async fn transact<T, F>(&self, f: &F) -> GroupResult<T>
    where
        T: Send,
        F: Fn(&mut GroupState) -> T + Send + Sync,
    {
        self.with_group(f).await
    }
}

fn member(row: &AnyRow) -> Result<(String, MemberState), sqlx::Error> {
    Ok((
        row.try_get(0)?,
        MemberState {
            metadata: row.try_get(1)?,
            last_seen: row.try_get(2)?,
            in_generation: row.try_get::<i64, _>(3)? != 0,
            joining: row.try_get::<i64, _>(4)? != 0,
            assignment: row.try_get(5)?,
        },
    ))
}
