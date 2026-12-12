//! Group coordination over a shared store, with the semantics of Kafka's
//! coordinator (and of the in-memory one): a join starts a rebalance, the
//! generation completes once every live member rejoined (or the rebalance
//! timeout expires), heartbeats report rebalances, and members silent for
//! longer than the session timeout are evicted.
//!
//! A store keeps a [`GroupState`] and changes it atomically
//! ([`GroupStorage::transact`]): a SQL transaction that locks the group row,
//! a compare-and-set on a key-value entry... [`CoordinatedGroupClient`]
//! runs the protocol on top of it. The hosts' clocks are the time base.

use std::collections::BTreeMap;
use std::future::Future;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::group::{GroupClient, GroupError, GroupResult, JoinOutcome};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct GroupMeta {
    pub generation: i64,
    pub rebalancing: bool,
    pub rebalance_started: i64,
    /// The rebalance started from an empty group (initial delay applies).
    pub initial: bool,
    pub leader: String,
    /// Generation whose assignments the leader sent, -1 if none.
    pub assigned_generation: i64,
}

impl Default for GroupMeta {
    fn default() -> Self {
        GroupMeta {
            generation: 0,
            rebalancing: false,
            rebalance_started: 0,
            initial: false,
            leader: String::new(),
            assigned_generation: -1,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MemberState {
    pub metadata: Vec<u8>,
    pub last_seen: i64,
    pub in_generation: bool,
    pub joining: bool,
    pub assignment: Option<Vec<u8>>,
}

/// A group as loaded from the tables.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct GroupState {
    pub group: GroupMeta,
    pub members: BTreeMap<String, MemberState>,
}

/// Timeouts of the group, in milliseconds.
#[derive(Debug, Clone, Copy)]
pub struct Timeouts {
    pub session: i64,
    pub rebalance: i64,
    pub initial_delay: i64,
}

impl GroupState {
    pub fn in_generation(&self, id: &str) -> bool {
        self.members.get(id).is_some_and(|m| m.in_generation)
    }

    pub fn joining(&self, id: &str) -> bool {
        self.members.get(id).is_some_and(|m| m.joining)
    }

    pub fn touch(&mut self, id: &str, now: i64) {
        if let Some(m) = self.members.get_mut(id) {
            m.last_seen = now;
        }
    }

    pub fn start_rebalance(&mut self, now: i64) {
        if !self.group.rebalancing {
            self.group.rebalancing = true;
            self.group.rebalance_started = now;
            self.group.initial = !self.members.values().any(|m| m.in_generation);
            for m in self.members.values_mut() {
                m.joining = false;
            }
        }
    }

    /// Evicts members silent for longer than the session timeout.
    pub fn expire(&mut self, now: i64, t: Timeouts) {
        let expired: Vec<String> = self
            .members
            .iter()
            .filter(|(_, m)| now - m.last_seen > t.session)
            .map(|(id, _)| id.clone())
            .collect();
        for id in expired {
            if let Some(m) = self.members.remove(&id)
                && m.in_generation
            {
                self.start_rebalance(now);
            }
        }
    }

    /// Completes the pending rebalance if possible.
    pub fn try_complete(&mut self, now: i64, t: Timeouts) -> bool {
        if !self.group.rebalancing || !self.members.values().any(|m| m.joining) {
            return false;
        }
        let elapsed = now - self.group.rebalance_started;
        let all_joined = self
            .members
            .values()
            .filter(|m| m.in_generation)
            .all(|m| m.joining)
            && (!self.group.initial || elapsed >= t.initial_delay);
        if !(all_joined || elapsed >= t.rebalance) {
            return false;
        }
        self.group.generation += 1;
        for m in self.members.values_mut() {
            m.in_generation = m.joining;
            m.joining = false;
            m.assignment = None;
        }
        self.group.leader = self
            .members
            .iter()
            .find(|(_, m)| m.in_generation)
            .map(|(id, _)| id.clone())
            .unwrap_or_default();
        self.group.rebalancing = false;
        self.group.assigned_generation = -1;
        true
    }
}

/// Milliseconds since the epoch.
pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

/// A store of group states, changed atomically.
pub trait GroupStorage: Send + Sync {
    /// Applies `f` to the state of the group (a default one if the group
    /// is new) and stores the result, atomically with respect to the other
    /// members. Conflicts and transient failures are
    /// [`GroupError::Retriable`].
    fn transact<T, F>(&self, f: &F) -> impl Future<Output = GroupResult<T>> + Send
    where
        T: Send,
        F: Fn(&mut GroupState) -> T + Send + Sync;
}

/// A member of a group coordinated through a [`GroupStorage`].
pub struct CoordinatedGroupClient<S> {
    storage: S,
    group_id: String,
    member_id: String,
    timeouts: Timeouts,
    poll_interval: Duration,
}

impl<S: GroupStorage> CoordinatedGroupClient<S> {
    /// `initial_delay` lets members starting together land in the first
    /// generation; `poll_interval` is how often a member waiting for a
    /// rebalance looks at the group.
    pub fn new(
        storage: S,
        group_id: &str,
        session_timeout: Duration,
        rebalance_timeout: Duration,
        initial_delay: Duration,
        poll_interval: Duration,
    ) -> Self {
        let ms = |d: Duration| d.as_millis() as i64;
        CoordinatedGroupClient {
            storage,
            group_id: group_id.to_owned(),
            member_id: String::new(),
            timeouts: Timeouts {
                session: ms(session_timeout),
                rebalance: ms(rebalance_timeout),
                initial_delay: ms(initial_delay.min(rebalance_timeout)),
            },
            poll_interval,
        }
    }

    pub fn member_id(&self) -> &str {
        &self.member_id
    }

    /// Runs `f` on the group, retrying transient failures a few times.
    async fn transact<T: Send>(
        &self,
        f: impl Fn(&mut GroupState) -> T + Send + Sync,
    ) -> GroupResult<T> {
        let mut attempt = 0;
        loop {
            match self.storage.transact(&f).await {
                Err(GroupError::Retriable(e)) if attempt < 30 => {
                    attempt += 1;
                    tracing::debug!(group = %self.group_id, "retrying group operation: {e}");
                    // Random backoff, so that members writing together
                    // (optimistic stores) stop colliding.
                    let ceiling =
                        self.poll_interval.as_micros().max(1000) * (1u128 << attempt.min(5));
                    let wait = uuid::Uuid::new_v4().as_u128() % ceiling;
                    tokio::time::sleep(Duration::from_micros(wait as u64)).await;
                }
                other => return other,
            }
        }
    }
}

enum Joined {
    Done(JoinOutcome),
    Evicted,
    Waiting,
}

enum Synced {
    Done(Bytes),
    Rebalance,
    Waiting,
}

#[async_trait]
impl<S: GroupStorage> GroupClient for CoordinatedGroupClient<S> {
    async fn join(&mut self, metadata: Bytes) -> GroupResult<JoinOutcome> {
        if self.member_id.is_empty() {
            self.member_id = format!("member-{}", uuid::Uuid::new_v4());
        }
        let me = self.member_id.clone();
        let metadata = metadata.to_vec();
        self.transact(|st| {
            let now = now_ms();
            st.start_rebalance(now);
            let m = st.members.entry(me.clone()).or_insert_with(|| MemberState {
                metadata: Vec::new(),
                last_seen: now,
                in_generation: false,
                joining: false,
                assignment: None,
            });
            m.metadata = metadata.clone();
            m.last_seen = now;
            m.joining = true;
        })
        .await?;
        let t = self.timeouts;
        loop {
            let joined = self
                .transact(|st| {
                    let now = now_ms();
                    st.touch(&me, now);
                    st.expire(now, t);
                    st.try_complete(now, t);
                    if !st.group.rebalancing && st.in_generation(&me) {
                        let leader = st.group.leader.clone();
                        return Joined::Done(JoinOutcome {
                            generation: st.group.generation as i32,
                            member_id: me.clone(),
                            members: if leader == me {
                                st.members
                                    .iter()
                                    .filter(|(_, m)| m.in_generation)
                                    .map(|(id, m)| (id.clone(), Bytes::from(m.metadata.clone())))
                                    .collect()
                            } else {
                                Vec::new()
                            },
                            leader_id: leader,
                        });
                    }
                    if !st.joining(&me) && (!st.group.rebalancing || !st.members.contains_key(&me))
                    {
                        return Joined::Evicted;
                    }
                    Joined::Waiting
                })
                .await?;
            match joined {
                Joined::Done(outcome) => return Ok(outcome),
                Joined::Evicted => {
                    self.member_id.clear();
                    return Err(GroupError::UnknownMember);
                }
                Joined::Waiting => tokio::time::sleep(self.poll_interval).await,
            }
        }
    }

    async fn sync(
        &mut self,
        generation: i32,
        assignments: Vec<(String, Bytes)>,
    ) -> GroupResult<Bytes> {
        let me = self.member_id.clone();
        let generation = generation as i64;
        let assignments: BTreeMap<String, Vec<u8>> = assignments
            .into_iter()
            .map(|(id, a)| (id, a.to_vec()))
            .collect();
        let current = self
            .transact(|st| {
                st.touch(&me, now_ms());
                if st.group.rebalancing || st.group.generation != generation {
                    return false;
                }
                if st.group.leader == me {
                    for (id, m) in st.members.iter_mut() {
                        if m.in_generation {
                            m.assignment = Some(assignments.get(id).cloned().unwrap_or_default());
                        }
                    }
                    st.group.assigned_generation = generation;
                }
                true
            })
            .await?;
        if !current {
            return Err(GroupError::Rebalance);
        }
        loop {
            let synced = self
                .transact(|st| {
                    st.touch(&me, now_ms());
                    if st.group.rebalancing || st.group.generation != generation {
                        return Synced::Rebalance;
                    }
                    if st.group.assigned_generation == generation {
                        let mine = st
                            .members
                            .get(&me)
                            .and_then(|m| m.assignment.clone())
                            .unwrap_or_default();
                        return Synced::Done(Bytes::from(mine));
                    }
                    Synced::Waiting
                })
                .await?;
            match synced {
                Synced::Done(a) => return Ok(a),
                Synced::Rebalance => return Err(GroupError::Rebalance),
                Synced::Waiting => tokio::time::sleep(self.poll_interval).await,
            }
        }
    }

    async fn heartbeat(&mut self, generation: i32) -> GroupResult<()> {
        let me = self.member_id.clone();
        let t = self.timeouts;
        let result = self
            .transact(|st| {
                let now = now_ms();
                st.touch(&me, now);
                st.expire(now, t);
                if !st.in_generation(&me) && !st.joining(&me) {
                    Err(GroupError::UnknownMember)
                } else if st.group.rebalancing || st.group.generation != generation as i64 {
                    Err(GroupError::Rebalance)
                } else {
                    Ok(())
                }
            })
            .await?;
        if matches!(result, Err(GroupError::UnknownMember)) {
            self.member_id.clear();
        }
        result
    }

    async fn leave(&mut self) -> GroupResult<()> {
        if self.member_id.is_empty() {
            return Ok(());
        }
        let me = self.member_id.clone();
        self.transact(|st| {
            if let Some(m) = st.members.remove(&me)
                && m.in_generation
                && st.members.values().any(|m| m.in_generation)
            {
                st.start_rebalance(now_ms());
            }
        })
        .await?;
        self.member_id.clear();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const T: Timeouts = Timeouts {
        session: 300,
        rebalance: 2000,
        initial_delay: 100,
    };

    fn join(st: &mut GroupState, id: &str, now: i64) {
        st.start_rebalance(now);
        st.members.insert(
            id.to_owned(),
            MemberState {
                metadata: id.as_bytes().to_vec(),
                last_seen: now,
                in_generation: st.in_generation(id),
                joining: true,
                assignment: None,
            },
        );
    }

    #[test]
    fn first_generation_waits_for_the_initial_delay() {
        let mut st = GroupState::default();
        join(&mut st, "a", 0);
        assert!(!st.try_complete(50, T));
        join(&mut st, "b", 60);
        assert!(st.try_complete(120, T));
        assert_eq!(st.group.generation, 1);
        assert_eq!(st.group.leader, "a");
        assert!(st.in_generation("a") && st.in_generation("b"));
    }

    #[test]
    fn rebalance_waits_for_every_member_or_the_timeout() {
        let mut st = GroupState::default();
        join(&mut st, "a", 0);
        join(&mut st, "b", 0);
        assert!(st.try_complete(200, T));
        join(&mut st, "c", 1000);
        assert!(!st.try_complete(1001, T));
        join(&mut st, "a", 1002);
        assert!(!st.try_complete(1003, T));
        // b never rejoins: dropped at the rebalance timeout.
        st.touch("b", 2900);
        assert!(st.try_complete(3001, T));
        assert_eq!(st.group.generation, 2);
        assert!(!st.in_generation("b"));
    }

    #[test]
    fn silent_members_are_evicted() {
        let mut st = GroupState::default();
        join(&mut st, "a", 0);
        join(&mut st, "b", 0);
        assert!(st.try_complete(200, T));
        st.touch("a", 450);
        st.expire(450, T);
        assert!(!st.members.contains_key("b"));
        assert!(st.group.rebalancing);
    }
}
