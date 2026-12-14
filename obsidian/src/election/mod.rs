//! Election provides leader election for a group of participants sharing a journal.

mod proposal;
mod seq_waiters;
#[cfg(test)]
mod tests;

use std::collections::VecDeque;
use std::future::Future;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::Weak;
use std::time::Duration;

use anyhow::anyhow;
use async_stream::try_stream;
use async_trait::async_trait;
use futures::future::pending;
use futures::Stream;
use futures::StreamExt;
use obsidian_external::Journal;
use obsidian_util::jittered_ticker;
use obsidian_util::AtomicInstant;
use obsidian_util::Retry;
use obsidian_util::StateMachine;
use obsidian_util::Watchable;
use obsidian_util::WithBackground;
use tokio::select;
use tokio::sync::Notify;
use tokio::time::interval;
use tokio::time::sleep_until;
use tokio::time::Instant;
use tokio_stream::wrappers::IntervalStream;
use tracing::info_span;
use tracing::Instrument;
use uuid::Uuid;

pub(crate) use crate::election::proposal::Proposal;
use crate::election::proposal::ProposalType;
use crate::election::seq_waiters::SeqWaiters;
use crate::util::AtomicTimestamp;
use crate::JournalSeq;
use crate::Timestamp;

/// A Participant is a member of a replica group. The purpose of election is to select a single
/// leader, who then has the right to append to a journal and serve reads without consulting any
/// other participants.
///
/// Participants transition back and forth between leaders and followers. If the leader departs
/// (intentionally or accidentally), the remaining participants will elect a new leader.
///
/// For any of this to work, we need to guarantee that there is at most one leader at any point in
/// time. "Point in time" is defined along two dimensions:
///
/// - Logical, that is, that segments of the journal have at most one leader. This prevents
///   split-braining where different participants apply a different set of writes from each other.
///   This is absolutely guaranteed by the rules of proposal acceptance below. Writes are
///   guaranteed not to split brain.
/// - Real-time. We also need to guarantee that there is only one participant behaving as a leader
///   for the purpose of reads at any given time, otherwise we get split-brains where writes that
///   have been applied to one leader are not visible on another participant claiming to serve
///   latest reads. This is resolved with timing assumptions, which assumes some (loose) amount of
///   clock synchronization for correctness. This is on the order of seconds, which is generally an
///   achievable guarantee to provide, but it's still worth noting that if the clocks in the system
///   get far out of sync the system may not behave correctly.
pub struct Participant<TEntry, TLeader, TFollower>(
    WithBackground<ParticipantInner<TEntry, TLeader, TFollower>>,
);

struct ParticipantInner<TEntry, TLeader, TFollower> {
    // No function other than attached to log lines/error messages for debugging.
    name: String,

    journal: Arc<dyn Journal<Proposal<TEntry>>>,
    accepted_seqs: Arc<SeqWaiters>,

    heartbeat_interval: Duration,
    renew_interval: Duration,
    lease_duration: Duration,
    lease_grace_period: Duration,

    // This is Option just for the convenience of take() when promoting/demoting. It's always Some
    // when not transitioning.
    state_machine: StateMachine<Option<InnerParticipantState<TLeader, TFollower>>>,
    // Just for the sake of became_leader_at_subscribe().
    became_leader_at: Watchable<Option<JournalSeq>>,
    poison: Arc<AtomicBool>,
    abandon: Arc<Notify>,
    // Sequence numbers that are appropriate to Journal::trim() to.
    checkpoints: Arc<Mutex<RetainedSeqs>>,
}

enum InnerParticipantState<TLeader, TFollower> {
    Leader {
        leader: TLeader,
        lease_end: Arc<AtomicTimestamp>,
        // The instant of the start of the write of the last seen Acquire by us. Since the Acquire
        // takes some amount of time, it's important that we start counting from the _start_ of
        // this operation rather than the end, so that our idea of expiration is a lower bound.
        last_confirmation: AtomicInstant,
    },
    Follower(TFollower),
}

impl<TLeader, TFollower> InnerParticipantState<TLeader, TFollower> {
    fn as_participant_state(&self) -> ParticipantState<'_, TLeader, TFollower> {
        match self {
            InnerParticipantState::Leader { leader, .. } => ParticipantState::Leader(leader),
            InnerParticipantState::Follower(follower) => ParticipantState::Follower(follower),
        }
    }
}

pub enum ParticipantState<'a, TLeader, TFollower> {
    Leader(&'a TLeader),
    Follower(&'a TFollower),
}

// TODO: This is a pretty poor name for this because it doesn't last as long as a participant, if
// we abandon a lease we have to change it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ParticipantId(Uuid);

impl ParticipantId {
    fn new() -> Self {
        Self(Uuid::new_v4())
    }
}

pub trait FollowerBuilder<TEntry, TFollower> {
    fn build(&self) -> TFollower;
}

#[async_trait]
pub trait Leader<TEntry, TFollower> {
    async fn demote(self) -> anyhow::Result<TFollower>;
}

#[async_trait]
pub trait Follower<TEntry, TLeader> {
    async fn process(&self, seq: JournalSeq, entry: TEntry);
    async fn promote(self, writer: JournalWriter<TEntry>) -> anyhow::Result<TLeader>;
}

/// A JournalWriter is used to append entries into the journal, usually used as a write-ahead.
///
/// A JournalWriter is associated with a particular leadership lease. That is, the JournalWriter
/// passed to [`Follower::promote`] will not accept any further writes after the call to
/// [`Leader::demote`].
pub struct JournalWriter<TEntry> {
    name: String,

    participant_id: ParticipantId,
    journal: Arc<dyn Journal<Proposal<TEntry>>>,
    lease_end: Weak<AtomicTimestamp>,
    accepted_seqs: Arc<SeqWaiters>,
    poison: Arc<AtomicBool>,
    abandon: Arc<Notify>,
    checkpoints: Arc<Mutex<RetainedSeqs>>,
}

impl<TEntry> JournalWriter<TEntry>
where
    TEntry: Send + Sync + 'static,
{
    /// Append an entry to the journal.
    ///
    /// Contrary to many other operations, if append errors, the entry was definitely not appended.
    /// This is odd because normally it is possible for an error to occur after a write completed
    /// but before a response was received.
    ///
    /// If append is left in this kind of indeterminate state, it instead blocks forever and causes
    /// a recovery. This will cause a new, empty follower to be created from
    /// [`FollowerBuilder::build`] which will then process the journal to become up-to-date. This
    /// inherently will resolve the indeterminate write, since eventually some election participant
    /// will be able to acquire a lease. This means either the indeterminate write already
    /// succeeded (and so appears in the journal before the lease acquisition), or it has yet to
    /// succeed in which case it will not be accepted because all future leaders will have a
    /// different participant ID than the one on the write.
    pub async fn append(&self, entry: TEntry) -> anyhow::Result<JournalSeq> {
        let lease_end = {
            if let Some(lease_end) = self.lease_end.upgrade() {
                lease_end.load()
            } else {
                return Err(anyhow!("{} cannot append: lease expired", self.name));
            }
        };

        let ts = Timestamp::now();
        if ts > lease_end {
            return Err(anyhow!("{} cannot append: lease expired", self.name));
        }

        if self.poison.load(Ordering::SeqCst) {
            return Err(anyhow!(
                "{} cannot append: participant state changing",
                self.name
            ));
        }

        let wait = self.accepted_seqs.register();
        let seq = match self
            .journal
            .append(Proposal {
                participant_id: self.participant_id,
                timestamp: ts,
                proposal_type: ProposalType::Append(entry),
            })
            .await
        {
            Ok(seq) => seq,
            Err(e) => {
                log::error!(
                    "{} error returned from journal append, abandoning lease to enter recovery: {}",
                    self.name,
                    e,
                );

                self.abandon.notify_one();

                // This function is called from inside of a with_state which'll get cancelled by
                // the lease abandon, we want to block until then to make sure we don't e.g.
                // release mutexes that protect the state that we're now unsure of because the
                // write errored.
                pending::<()>().await;
                unreachable!();
            }
        };
        let accepted = wait
            .wait(seq)
            .instrument(info_span!("wait for accept"))
            .await;
        if !accepted {
            return Err(anyhow!("{} entry not accepted", self.name));
        }

        Ok(seq)
    }

    /// Remove old entries from the journal. The journal will retain items _at least_ as old as
    /// [`before`] but may retain more. Returns the actual sequence number trimmed to.
    pub async fn trim_upper_bound(&self, before: JournalSeq) -> anyhow::Result<JournalSeq> {
        // If we start with `accepted_proposals` just anywhere in the middle of the journal we
        // might accept an acquire that should have been rejected based on an accept earlier in the
        // journal than where we started. To avoid this, we need to guarantee that a trim always
        // happens at a position with a successful acquire in it, which is what we place into
        // `checkpoints`.

        let checkpoint = self
            .checkpoints
            .lock()
            .unwrap()
            .last_less_or_equal(before)
            .ok_or_else(|| anyhow!("no checkpoint available to trim to"))?;

        self.journal.trim(checkpoint).await?;

        Ok(checkpoint)
    }
}

impl<TEntry, TLeader, TFollower> Participant<TEntry, TLeader, TFollower>
where
    TEntry: Send + Sync + 'static,
    TLeader: Leader<TEntry, TFollower> + Send + Sync + 'static,
    TFollower: Follower<TEntry, TLeader> + Send + Sync + 'static,
{
    pub fn new<TFollowerBuilder>(
        name: String,
        journal: Arc<dyn Journal<Proposal<TEntry>>>,
        follower_builder: TFollowerBuilder,
        lease_duration: Duration,
    ) -> Participant<TEntry, TLeader, TFollower>
    where
        TFollowerBuilder: FollowerBuilder<TEntry, TFollower> + Send + Sync + 'static,
    {
        let inner = WithBackground::new(ParticipantInner {
            name,
            journal,
            accepted_seqs: Arc::new(SeqWaiters::new()),
            lease_duration,
            heartbeat_interval: lease_duration * 3 / 10,
            renew_interval: lease_duration * 3 / 10,
            lease_grace_period: lease_duration * 2 / 10,
            state_machine: StateMachine::new(Some(InnerParticipantState::Follower(
                follower_builder.build(),
            ))),
            became_leader_at: Watchable::new(None),
            poison: Arc::new(AtomicBool::new(false)),
            abandon: Arc::new(Notify::new()),
            checkpoints: Arc::new(Mutex::new(RetainedSeqs::new(vec![
                Retention {
                    window: Duration::from_secs(60),
                    interval: Duration::from_secs(5),
                },
                Retention {
                    window: Duration::from_mins(5),
                    interval: Duration::from_secs(30),
                },
                Retention {
                    window: Duration::from_mins(30),
                    interval: Duration::from_secs(60),
                },
                Retention {
                    window: Duration::from_hours(6),
                    interval: Duration::from_mins(5),
                },
            ]))),
        });

        inner.spawn(async move |participant| {
            Retry::new()
                .indefinitely(&|| async {
                    let participant_id = ParticipantId::new();
                    log::info!("{} joining as {:?}", participant.name, participant_id);
                    if let Err(e) = participant.background_process(participant_id).await {
                        log::warn!(
                            "{} error during Participant::background_process: {}",
                            participant.name,
                            e
                        );
                    }
                    participant.poison.store(true, Ordering::SeqCst);
                    participant
                        .state_machine
                        .transition(async |state| {
                            *state =
                                Some(InnerParticipantState::Follower(follower_builder.build()));
                        })
                        .await;
                    participant.poison.store(false, Ordering::SeqCst);
                    Err::<(), anyhow::Error>(anyhow!(
                        "{} background_process terminated",
                        participant.name,
                    ))
                })
                .await;
        });

        Participant(inner)
    }

    /// Do some action with the current state of the participant. Calls `f`, supplying whether this
    /// participant is currently a leader or a follower.
    ///
    /// `f`'s future may be cancelled if the participant needs to change state, for example because
    /// this participant's lease expired and we need to demote.
    pub async fn with_state<F, T, E>(&self, f: F) -> Result<T, E>
    where
        F: AsyncFnOnce(ParticipantState<TLeader, TFollower>) -> Result<T, E>,
        T: Send + 'static,
        E: From<anyhow::Error> + Send + 'static,
    {
        self.0
            .state_machine
            .with_state(async |state| {
                if self.0.poison.load(Ordering::SeqCst) {
                    return Err(anyhow!(
                        "{} aborted operation: participant state change requested",
                        self.0.name,
                    )
                    .into());
                }

                let out = f(state
                    .as_ref()
                    .ok_or_else(|| anyhow!("{} no participant state present", self.0.name))?
                    .as_participant_state())
                .await?;

                if let Some(InnerParticipantState::Leader {
                    last_confirmation, ..
                }) = state
                {
                    if self.0.poison.load(Ordering::SeqCst) {
                        return Err(anyhow!(
                            "{} aborted operation: participant state change requested",
                            self.0.name
                        )
                        .into());
                    }
                    if Instant::now().duration_since(last_confirmation.load())
                        > self
                            .0
                            .lease_duration
                            .saturating_sub(self.0.lease_grace_period)
                    {
                        return Err(anyhow!(
                            "{} aborted operation: lease expired before completion",
                            self.0.name
                        )
                        .into());
                    }
                }

                Ok(out)
            })
            .await
    }

    pub fn became_leader_at_subscribe(&self) -> (Option<JournalSeq>, impl Future<Output = ()>) {
        self.0.became_leader_at.get()
    }
}

impl<TEntry, TLeader, TFollower> ParticipantInner<TEntry, TLeader, TFollower>
where
    TEntry: Send + Sync + 'static,
    TLeader: Leader<TEntry, TFollower> + Send + Sync + 'static,
    TFollower: Follower<TEntry, TLeader> + Send + Sync + 'static,
{
    fn next_timestamp(&self) -> Timestamp {
        Timestamp::now()
    }

    fn propose_at(
        &self,
        participant_id: ParticipantId,
        ts: Timestamp,
        proposal_type: ProposalType<TEntry>,
    ) {
        tokio::spawn({
            let journal = Arc::clone(&self.journal);

            async move {
                let _ = journal
                    .append(Proposal {
                        participant_id,
                        timestamp: ts,
                        proposal_type,
                    })
                    .await;
            }
        });
    }

    async fn promote_or_extend(
        &self,
        participant_id: ParticipantId,
        seq: JournalSeq,
        new_lease_end: Timestamp,
        new_confirmation: Instant,
    ) -> anyhow::Result<()> {
        self.state_machine
            .maybe_transition(
                |state| {
                    if let Some(InnerParticipantState::Leader {
                        lease_end,
                        last_confirmation,
                        ..
                    }) = state
                    {
                        lease_end.store(new_lease_end);
                        last_confirmation.store(new_confirmation);
                        return false;
                    }
                    true
                },
                async |state| {
                    let lease_end = Arc::new(AtomicTimestamp::new(new_lease_end));
                    let leader = match state.take().unwrap() {
                        InnerParticipantState::Leader { leader, .. } => leader,
                        InnerParticipantState::Follower(follower) => {
                            let journal_writer = JournalWriter {
                                name: self.name.clone(),
                                participant_id,
                                journal: Arc::clone(&self.journal),
                                lease_end: Arc::downgrade(&lease_end),
                                accepted_seqs: Arc::clone(&self.accepted_seqs),
                                abandon: Arc::clone(&self.abandon),
                                poison: Arc::clone(&self.poison),
                                checkpoints: Arc::clone(&self.checkpoints),
                            };
                            log::info!("{} promoting to leader", self.name);
                            follower.promote(journal_writer).await?
                        }
                    };
                    *state = Some(InnerParticipantState::Leader {
                        leader,
                        lease_end,
                        last_confirmation: AtomicInstant::new(new_confirmation),
                    });
                    self.became_leader_at.set(Some(seq));

                    Ok(())
                },
            )
            .await
            .unwrap_or(Ok(()))
    }

    async fn demote_if_leader(&self) -> anyhow::Result<()> {
        self.state_machine
            .maybe_transition(
                |state| !matches!(state, Some(InnerParticipantState::Follower(_))),
                async |state| {
                    let follower = match state.take().unwrap() {
                        InnerParticipantState::Leader { leader, .. } => {
                            log::info!("{} demoting to follower", self.name);
                            leader.demote().await?
                        }
                        InnerParticipantState::Follower(follower) => follower,
                    };
                    *state = Some(InnerParticipantState::Follower(follower));
                    self.became_leader_at.set(None);
                    Ok(())
                },
            )
            .await
            .unwrap_or(Ok(()))
    }

    async fn process(&self, seq: JournalSeq, entry: TEntry) {
        self.state_machine
            .with_state(async |state| {
                if let InnerParticipantState::Follower(follower) = state.as_ref().unwrap() {
                    follower.process(seq, entry).await;
                }
                Ok::<_, anyhow::Error>(())
            })
            .await
            .expect("transition is not supposed to happen concurrently with process")
    }

    async fn background_process(&self, participant_id: ParticipantId) -> anyhow::Result<()> {
        let mut accepted = accepted_proposals(
            self.journal
                .tail(self.journal.oldest_available().await?)
                .boxed(),
        )
        .boxed();

        let mut renew_ticker = ticker(self.renew_interval);
        let mut heartbeat_ticker = Box::pin(jittered_ticker(self.heartbeat_interval));
        // True if we've published a Heartbeat that we haven't observed in the stream yet.
        let mut pending_heartbeat = false;
        // Some if we've published an Acquire message that we haven't observed in the stream yet.
        let mut pending_acquire: Option<Instant> = None;

        let mut current_lease = None;
        let mut self_lease_expiration: Option<Instant> = None;

        let mut last_ts = Timestamp::now();
        let mut try_acquire = false;

        loop {
            if try_acquire && pending_acquire.is_none() {
                let ts = Timestamp::now_after(last_ts);
                last_ts = ts;
                let lease_end = Timestamp::from_micros(
                    ts.as_micros() + (self.lease_duration.as_micros() as u64),
                );
                pending_acquire = Some(Instant::now());
                self.propose_at(participant_id, ts, ProposalType::Acquire { lease_end });
                try_acquire = false;
            }

            let self_leader = match current_lease {
                Some((current_participant_id, _)) => current_participant_id == participant_id,
                _ => false,
            };

            let abandon = self.abandon.notified();

            select! {
                next = StreamExt::next(&mut accepted) => {
                    let (seq, ratification) = next
                        .transpose()?
                        .ok_or_else(|| anyhow!("{} journal tail ended", self.name))?;

                    match ratification {
                        Ratification::Accepted(proposal) => {
                            self.accepted_seqs.observe(seq);
                            match proposal.proposal_type {
                                ProposalType::Acquire{lease_end, ..} => {
                                    self.checkpoints.lock().unwrap().push(Instant::now(), seq);
                                    current_lease = Some((proposal.participant_id, lease_end));
                                    if proposal.participant_id == participant_id {
                                        let start = pending_acquire
                                                .ok_or_else(|| {
                                                    anyhow!("{} received acquire that was not pending", self.name)
                                                })?;
                                        pending_acquire = None;
                                        self
                                            .promote_or_extend(participant_id, seq, lease_end, start)
                                            .await?;
                                        self_lease_expiration = Some(
                                            start + self.lease_duration - self.lease_grace_period,
                                        );
                                    } else {
                                        self.demote_if_leader().await?;
                                        self_lease_expiration = None;
                                    }
                                },
                                ProposalType::Relinquish => {
                                    current_lease = None;
                                    if proposal.participant_id == participant_id {
                                        self.demote_if_leader().await?;
                                        self_lease_expiration = None;
                                    }
                                },
                                ProposalType::Append(entry) => {
                                    self.process(seq, entry).await;
                                },
                                ProposalType::Heartbeat => {
                                    if proposal.participant_id == participant_id {
                                        pending_heartbeat = false;

                                        // Receiving a heartbeat of our own means we're as close to
                                        // 'now' in the journal as we can be, since we only ever have
                                        // one in flight.
                                        let current_lease_expired = match current_lease {
                                            Some((_, lease_end)) => Timestamp::now() > lease_end,
                                            None => true,
                                        };
                                        if current_lease_expired && pending_acquire.is_none() {
                                            try_acquire = true;
                                        }
                                    }
                                },
                            }
                        },
                        Ratification::Rejected(proposal) => {
                            if let ProposalType::Acquire{..} = proposal.proposal_type {
                                if proposal.participant_id == participant_id {
                                    pending_acquire = None;
                                }
                            }
                        },
                    }
                },
                _ = StreamExt::next(&mut heartbeat_ticker), if !pending_heartbeat => {
                    let ts = Timestamp::now_after(last_ts);
                    last_ts = ts;
                    self.propose_at(participant_id, ts, ProposalType::Heartbeat);
                    pending_heartbeat = true;
                },
                _ = StreamExt::next(&mut renew_ticker),
                    if self_leader && pending_acquire.is_none() => {
                    try_acquire = true;
                },
                _ = maybe_sleep_until(self_lease_expiration) => {
                    log::info!("{} demoting for lease expiration", self.name);
                    self.demote_if_leader().await?;
                    self_lease_expiration = None;
                    pending_acquire = None;
                    current_lease = None;
                },
                _ = abandon => {
                    return Err(anyhow!("{} abandoning lease to resolve errored append", self.name));
                },
            }
        }
    }
}

fn duration_until(ts: Timestamp) -> Duration {
    ts.saturating_duration_since(Timestamp::now())
}

fn ticker(x: Duration) -> IntervalStream {
    let mut s = interval(x);
    s.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    IntervalStream::new(s)
}

async fn maybe_sleep_until(x: Option<Instant>) {
    match x {
        Some(instant) => sleep_until(instant).await,
        None => futures::future::pending().await,
    }
}

enum Ratification<Entry> {
    Accepted(Proposal<Entry>),
    Rejected(Proposal<Entry>),
}

fn accepted_proposals<S, Entry>(
    mut proposals: S,
) -> impl Stream<Item = anyhow::Result<(JournalSeq, Ratification<Entry>)>>
where
    S: Stream<Item = anyhow::Result<(JournalSeq, Proposal<Entry>)>> + Send + Unpin,
{
    try_stream! {
        // NOTE: If we start anywhere in the middle we might accept an acquire that shouldn't have
        // been. We need to guarantee that a trim always happens at a position with a successful
        // acquire in it.

        let mut current_leader = None;

        while let Some((seq, proposal)) = proposals.next().await.transpose()? {
            if let ProposalType::Acquire { lease_end: new_lease_end, ..} = proposal.proposal_type {
                let accept_acquire = match current_leader {
                    Some((leader_participant_id, current_lease_end)) => {
                        // Accept if it's either a renewal by the previous leader, or if it's a new
                        // lease term after the previous one expired.
                        proposal.participant_id == leader_participant_id
                            || proposal.timestamp > current_lease_end
                    },
                    None => true,
                };

                if accept_acquire {
                    log::trace!(
                        "{:?} is leader for {:?} - {:?}",
                        proposal.participant_id,
                        proposal.timestamp,
                        new_lease_end,
                    );
                    current_leader = Some((proposal.participant_id, new_lease_end));
                } else {
                    log::trace!(
                        "acquire at {:?} {:?} by {:?} rejected",
                        seq,
                        proposal.timestamp,
                        proposal.participant_id,
                    );
                    yield (seq, Ratification::Rejected(proposal));
                    continue;
                }
            }

            // If this entry wasn't proposed by the current leader, or there is no leader, skip it.
            if !matches!(proposal.proposal_type, ProposalType::Heartbeat)
                && current_leader
                    .map(|(leader_participant_id, _)| {
                        proposal.participant_id != leader_participant_id
                    })
                    .unwrap_or(true)
            {
                log::trace!(
                    "proposal at {:?} {:?} by {:?} rejected",
                    seq,
                    proposal.timestamp,
                    proposal.participant_id,
                );
                yield (seq, Ratification::Rejected(proposal));
                continue;
            }

            // TODO: Make sure the timestamp is below the end of the lease term. That shouldn't
            // ever happen because the leader shouldn't ever make a proposal like that.

            if let ProposalType::Relinquish = proposal.proposal_type {
                current_leader = None;
            }

            yield (seq, Ratification::Accepted(proposal));
        }
    }
}

/// Holds onto ordered sequence numbers with varying retention over time. For example:
/// - For the last 5 minutes, one per 10 seconds
/// - For the last 30 minutes, one per minute
/// - For the last 4 hours, one per 10 minutes
struct RetainedSeqs {
    // In increasing order of Retention::window.
    entries: Vec<(Retention, VecDeque<(Instant, JournalSeq)>)>,
}

struct Retention {
    window: Duration,
    interval: Duration,
}

impl RetainedSeqs {
    pub fn new(mut retention_policy: Vec<Retention>) -> Self {
        retention_policy.sort_by_key(|retention| retention.window);

        Self {
            entries: retention_policy
                .into_iter()
                .map(|retention| (retention, VecDeque::new()))
                .collect(),
        }
    }

    pub fn push(&mut self, now: Instant, seq: JournalSeq) {
        self.maybe_push_in_level(0, now, seq);
        self.compact(now);
    }

    pub fn last_less_or_equal(&self, seq: JournalSeq) -> Option<JournalSeq> {
        for (_, seqs) in &self.entries {
            if seqs.is_empty() {
                continue;
            }

            let idx = seqs.partition_point(|(_, other_seq)| *other_seq <= seq);
            if idx == seqs.len() {
                break;
            }

            if seqs[idx].1 <= seq {
                return Some(seqs[0].1);
            }
        }
        None
    }

    fn maybe_push_in_level(&mut self, level: usize, instant: Instant, seq: JournalSeq) {
        let (retention, seqs) = &mut self.entries[level];
        if let Some((back_seq_instant, _)) = seqs.back() {
            if instant.duration_since(*back_seq_instant) >= retention.interval {
                seqs.push_back((instant, seq));
            }
        } else {
            seqs.push_back((instant, seq));
        }
    }

    // Promote sequence numbers to a larger retention window if they are now too old for the window
    // they're in, or remove them if there are already enough given the retention policy.
    fn compact(&mut self, now: Instant) {
        for i in 0..self.entries.len() {
            let window = self.entries[i].0.window;
            while let Some((seq_instant, seq)) = self.entries[i]
                .1
                .pop_front_if(|(seq_instant, _)| now.duration_since(*seq_instant) > window)
            {
                if i + 1 >= self.entries.len() {
                    continue;
                }

                self.maybe_push_in_level(i + 1, seq_instant, seq);
            }
        }
    }
}
