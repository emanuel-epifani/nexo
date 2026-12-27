//! Stream `Domain` impl: everything broker-specific the durable engine
//! needs. The machinery (drain, transaction, savepoints, commit, effects,
//! shutdown) lives in `crate::brokers::stream::durable::engine`.
//!
//! `Seek`/`Leave`/`Disconnect`/`Shutdown` are barrier requests: they stop
//! the drain so epoch changes are not held uncommitted behind a bulk publish batch.
//! Fetches may share one commit, bounded by the engine's fetch batch cap.
//! Consecutive publishes for the same stream fold into a
//! `PubRun` (one recipe call, seqs sliced back per command); consecutive
//! batch updates for the same (stream, group, consumer) fold into an
//! `UpdateRun` (one `update_batches` call, outcomes mapped back per command).

use std::collections::VecDeque;

use dashmap::DashMap;
use rusqlite::Connection;
use tokio::sync::watch;

use crate::brokers::stream::domain::message::{BatchUpdate, ConsumerIdentity, PubItem};
use crate::brokers::stream::domain::ops::{
    Command, Continuation, Effects, StreamDomain, StreamReply, StreamRequest,
};
use crate::brokers::stream::domain::recipes::{self, ExecCtx};
use crate::brokers::BrokerError;
use crate::brokers::stream::durable::{CmdError, Domain, Item, ReplyTx};

/// Max items a merged publish run may carry: bounds the rows one commit
/// writes so a queued barrier never waits behind an unbounded insert.
const MAX_PUB_RUN_ITEMS: usize = 4096;

const MAX_UPDATE_RUN_ITEMS: usize = 4096;

/// Per-stream watch signals: `published` is bumped on every commit carrying
/// new events (any group may now discover work); `groups[group]` is bumped
/// by commits that change that group's own obligations (acks, releases,
/// seeks, DLS operations). Removing the stream entry drops every sender,
/// which parked fetch waiters observe as `closed` → they resubmit and get
/// NOT_FOUND.
pub struct StreamWatches {
    pub published: watch::Sender<u64>,
    pub groups: DashMap<String, watch::Sender<u64>>,
}

impl Default for StreamWatches {
    fn default() -> Self {
        Self {
            published: watch::channel(0u64).0,
            groups: DashMap::new(),
        }
    }
}

pub type WatchMap = DashMap<String, StreamWatches>;

/// Internal reply envelope: the public `StreamReply` plus an optional
/// chained resubmission for empty pages that stopped mid-scan. Never leaves
/// the broker: the manager's own `PendingReply` unwraps it and drives the
/// chain, so `StreamRequest`/`StreamReply` keep their V2 public shape.
pub struct WorkerReply {
    pub reply: StreamReply,
    pub more: Option<Box<(StreamRequest, u64, u64)>>,
}

impl From<StreamReply> for WorkerReply {
    fn from(reply: StreamReply) -> Self {
        Self { reply, more: None }
    }
}

/// A merged run of same-key commands. Each carries its folded `Command`s:
/// ops keep their payloads (no copies), reply slots are peeled by
/// `take_replies`.
pub enum Run {
    Publish(Vec<Command>),
    Update(Vec<Command>),
}

impl Domain for StreamDomain {
    type Request = StreamRequest;
    type Reply = WorkerReply;
    type Continuation = Continuation;
    type Run = Run;
    type Effects = Effects;
    type Ctx = ExecCtx;
    type Watches = WatchMap;

    fn make_ctx(&self, now_ms: u64) -> ExecCtx {
        ExecCtx {
            now_ms,
            fetch_response_bytes: self.0,
        }
    }

    fn merge_effects(into: &mut Effects, from: Effects) {
        for pair in from.wakes {
            if !into.wakes.contains(&pair) {
                into.wakes.push(pair);
            }
        }
        for s in from.published {
            if !into.published.contains(&s) {
                into.published.push(s);
            }
        }
        for s in from.deleted_streams {
            if !into.deleted_streams.contains(&s) {
                into.deleted_streams.push(s);
            }
        }
        into.followups.extend(from.followups);
    }

    /// Commands whose replies order epoch changes against later work stop
    /// the drain so their commits are not delayed behind bulk writes.
    fn is_barrier(req: &StreamRequest) -> bool {
        matches!(
            req,
            StreamRequest::Seek { .. }
                | StreamRequest::Leave { .. }
                | StreamRequest::Disconnect { .. }
                | StreamRequest::Shutdown
        )
    }

    fn is_fetch(req: &StreamRequest) -> bool {
        matches!(req, StreamRequest::Fetch { .. })
    }

    fn is_shutdown(req: &StreamRequest) -> bool {
        matches!(req, StreamRequest::Shutdown)
    }

    fn execute(
        &self,
        conn: &Connection,
        req: &StreamRequest,
        ctx: &ExecCtx,
    ) -> Result<(WorkerReply, Effects), CmdError> {
        let (reply, mut fx) = recipes::execute(conn, req, ctx)?;
        let mut out = WorkerReply::from(reply);
        if let (Some((scanned, tail)), StreamRequest::Fetch {
            name,
            group,
            identity,
            limits,
        }) = (fx.scan_more.take(), req)
        {
            out.more = Some(Box::new((
                StreamRequest::Fetch {
                    name: name.clone(),
                    group: group.clone(),
                    identity: identity.clone(),
                    limits: *limits,
                },
                scanned,
                tail,
            )));
        }
        Ok((out, fx))
    }

    fn run_continuation(
        &self,
        conn: &Connection,
        cont: &Continuation,
        ctx: &ExecCtx,
    ) -> Result<Effects, CmdError> {
        recipes::run_continuation(conn, cont, ctx).map(|(_, fx)| fx)
    }

    /// Fold runs of consecutive mergeable commands into `Run::Update`
    /// (updates for the same stream/group/consumer) or `Run::Publish`
    /// (publishes for the same stream, capped by item count).
    fn merge_runs(&self, batch: Vec<Item<StreamDomain>>) -> Vec<Item<StreamDomain>> {
        fn update_key(cmd: &Command) -> Option<(&String, &String, &ConsumerIdentity)> {
            match &cmd.op {
                StreamRequest::UpdateBatch {
                    name,
                    group,
                    identity,
                    ..
                }
                | StreamRequest::UpdateBatches {
                    name,
                    group,
                    identity,
                    ..
                } => Some((name, group, identity)),
                _ => None,
            }
        }
        let mut out: Vec<Item<StreamDomain>> = Vec::with_capacity(batch.len());
        let mut pub_run_items = 0usize;
        let mut update_run_items = 0usize;
        for item in batch {
            if matches!(&item, Item::Cmd(cmd) if update_key(cmd).is_some()) {
                let Item::Cmd(cmd) = item else { unreachable!() };
                let n = match &cmd.op {
                    StreamRequest::UpdateBatch { .. } => 1,
                    StreamRequest::UpdateBatches { updates, .. } => updates.len(),
                    _ => unreachable!(),
                };
                if let Some(Item::Run(Run::Update(run))) = out.last_mut() {
                    if update_key(&run[0]) == update_key(&cmd)
                        && update_run_items + n <= MAX_UPDATE_RUN_ITEMS
                    {
                        update_run_items += n;
                        run.push(cmd);
                        continue;
                    }
                }
                update_run_items = n;
                out.push(Item::Run(Run::Update(vec![cmd])));
                continue;
            }
            if matches!(&item, Item::Cmd(cmd) if matches!(cmd.op, StreamRequest::Publish { .. }))
            {
                let Item::Cmd(cmd) = item else { unreachable!() };
                let StreamRequest::Publish { name, items } = &cmd.op else {
                    unreachable!()
                };
                if let Some(Item::Run(Run::Publish(run))) = out.last_mut() {
                    let StreamRequest::Publish {
                        name: run_name, ..
                    } = &run[0].op
                    else {
                        unreachable!()
                    };
                    if *run_name == *name && pub_run_items + items.len() <= MAX_PUB_RUN_ITEMS {
                        pub_run_items += items.len();
                        run.push(cmd);
                        continue;
                    }
                }
                pub_run_items = items.len();
                out.push(Item::Run(Run::Publish(vec![cmd])));
                continue;
            }
            out.push(item);
        }
        out
    }

    fn take_replies(run: &mut Run) -> Vec<Option<ReplyTx<WorkerReply>>> {
        match run {
            Run::Publish(cmds) | Run::Update(cmds) => {
                cmds.iter_mut().map(|c| c.reply.take()).collect()
            }
        }
    }

    /// Execute one merged run; the returned vec maps 1:1 to the peeled
    /// reply slots (publish: seq slices per command; update: one outcome per
    /// command shaped by its variant).
    fn execute_run(
        &self,
        conn: &Connection,
        run: Run,
        ctx: &ExecCtx,
    ) -> Result<(Vec<Result<WorkerReply, BrokerError>>, Effects), CmdError> {
        match run {
            Run::Publish(cmds) => {
                // Items move out of the commands (no payload copies);
                // `counts` maps each seq range back to its own reply.
                let mut name = String::new();
                let mut items: Vec<PubItem> = Vec::new();
                let mut counts: Vec<usize> = Vec::with_capacity(cmds.len());
                for mut cmd in cmds {
                    if let StreamRequest::Publish { name: n, items: it } = &mut cmd.op {
                        name = std::mem::take(n);
                        counts.push(it.len());
                        items.append(it);
                    } else {
                        unreachable!("publish run carries only publish commands")
                    }
                }
                let (reply, fx) = recipes::publish(conn, &name, &items, ctx)?;
                let mut seqs = match reply {
                    StreamReply::Published(seqs) => seqs.into_iter(),
                    _ => unreachable!("publish returns Published"),
                };
                let results = counts
                    .iter()
                    .map(|n| {
                        Ok(StreamReply::Published(
                            seqs.by_ref().take(*n).collect::<Vec<u64>>(),
                        )
                        .into())
                    })
                    .collect();
                Ok((results, fx))
            }
            Run::Update(cmds) => {
                let (name, group, identity) = match &cmds[0].op {
                    StreamRequest::UpdateBatch {
                        name,
                        group,
                        identity,
                        ..
                    }
                    | StreamRequest::UpdateBatches {
                        name,
                        group,
                        identity,
                        ..
                    } => (name, group, identity),
                    _ => unreachable!("update run carries only update commands"),
                };
                // Flatten every command's updates into one update_batches
                // call; `counts` remembers how many items each command owns
                // so replies can be sliced back per command.
                let mut updates: Vec<BatchUpdate> = Vec::new();
                let mut counts: Vec<usize> = Vec::with_capacity(cmds.len());
                for cmd in &cmds {
                    match &cmd.op {
                        StreamRequest::UpdateBatch { update, .. } => {
                            updates.push(*update);
                            counts.push(1);
                        }
                        StreamRequest::UpdateBatches { updates: more, .. } => {
                            updates.extend_from_slice(more);
                            counts.push(more.len());
                        }
                        _ => unreachable!("update run carries only update commands"),
                    }
                }
                let (outcomes, fx) =
                    recipes::update_batches(conn, name, group, identity, &updates, ctx)?;
                let mut outcomes = outcomes.into_iter();
                let results = cmds
                    .iter()
                    .zip(&counts)
                    .map(|(cmd, n)| {
                        let slice: Vec<Option<crate::brokers::BrokerErrorKind>> =
                            outcomes.by_ref().take(*n).collect();
                        match &cmd.op {
                            StreamRequest::UpdateBatch { .. } => match slice.into_iter().next() {
                                Some(Some(kind)) => Err(BrokerError::new(kind, "Batch update rejected")),
                                Some(None) => Ok(StreamReply::Unit.into()),
                                None => Err(BrokerError::new(
                                    crate::brokers::BrokerErrorKind::Internal,
                                    "Batch update produced no outcome",
                                )),
                            },
                            StreamRequest::UpdateBatches { updates: mine, .. } => {
                                let failures = mine
                                    .iter()
                                    .zip(slice)
                                    .filter_map(|(u, o)| o.map(|k| (u.receipt, k)))
                                    .collect();
                                Ok(StreamReply::BatchOutcome(failures).into())
                            }
                            _ => unreachable!(),
                        }
                    })
                    .collect();
                Ok((results, fx))
            }
        }
    }

    /// Post-commit side effects: group wakeups, deleted-stream invalidation,
    /// continuation scheduling.
    fn apply_effects(
        &self,
        watches: &WatchMap,
        effects: Effects,
        followups: &mut VecDeque<Continuation>,
    ) {
        for (stream, group) in effects.wakes {
            if let Some(w) = watches.get(&stream)
                && let Some(watch) = w.groups.get(&group)
            {
                watch.send_modify(|v| *v = v.wrapping_add(1));
            }
        }
        for name in effects.published {
            if let Some(w) = watches.get(&name) {
                w.published.send_modify(|v| *v = v.wrapping_add(1));
            }
        }
        for stream in effects.deleted_streams {
            watches.remove(&stream);
        }
        followups.extend(effects.followups);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::brokers::stream::domain::message::BatchDisposition;

    fn update_cmd(n: usize) -> Command {
        Command {
            op: StreamRequest::UpdateBatches {
                name: "s".into(),
                group: "g".into(),
                identity: ConsumerIdentity {
                    connection_id: "conn".into(),
                    consumer_id: "c".into(),
                    epoch: [0u8; 16],
                },
                updates: vec![
                    BatchUpdate {
                        receipt: [0u8; 16],
                        completed: 0,
                        disposition: BatchDisposition::Checkpoint,
                    };
                    n
                ],
            },
            bytes: 0,
            reply: None,
        }
    }

    #[test]
    fn update_runs_split_at_item_cap() {
        let domain = StreamDomain(1 << 20);
        let runs = domain.merge_runs(vec![
            Item::Cmd(update_cmd(3000)),
            Item::Cmd(update_cmd(3000)),
        ]);
        assert_eq!(runs.len(), 2);
        let runs = domain.merge_runs(vec![
            Item::Cmd(update_cmd(2000)),
            Item::Cmd(update_cmd(2000)),
        ]);
        assert_eq!(runs.len(), 1, "requests within the cap still fold");
        let runs = domain.merge_runs(vec![Item::Cmd(update_cmd(5000))]);
        assert_eq!(runs.len(), 1, "an oversized single request runs alone");
    }

    use bytes::Bytes;
    use tokio::sync::{mpsc, oneshot};

    use crate::brokers::stream::domain::definition::StreamConfig;
    use crate::brokers::stream::domain::message::{FetchLimits, PubItem};
    use crate::brokers::stream::domain::storage::SPEC;
    use crate::brokers::stream::durable::{EngineHandle, Store};
    use crate::brokers::stream::options::RetentionOptions;

    fn grouped_test_config() -> StreamConfig {
        StreamConfig {
            retention: RetentionOptions {
                max_age_ms: None,
                max_bytes: None,
            },
            max_ack_pending: 1000,
            max_ack_pending_bytes: 64 * 1024 * 1024,
            ack_wait_ms: 30_000,
            max_deliveries: 3,
        }
    }

    fn prepare_group(events: usize) -> (tempfile::TempDir, Store, ConsumerIdentity) {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(dir.path(), SPEC).unwrap();
        let ctx = ExecCtx {
            now_ms: 0,
            fetch_response_bytes: 1 << 20,
        };
        let reply = {
            let tx = store.conn.transaction().unwrap();
            recipes::execute(
                &tx,
                &StreamRequest::CreateStream {
                    name: "s".into(),
                    requested: grouped_test_config(),
                },
                &ctx,
            )
            .unwrap();
            recipes::execute(
                &tx,
                &StreamRequest::Publish {
                    name: "s".into(),
                    items: (0..events)
                        .map(|i| PubItem {
                            key: Bytes::new(),
                            payload: Bytes::copy_from_slice(&[i as u8]),
                        })
                        .collect(),
                },
                &ctx,
            )
            .unwrap();
            let (reply, _) = recipes::execute(
                &tx,
                &StreamRequest::Join {
                    name: "s".into(),
                    group: "g".into(),
                    connection_id: "conn".into(),
                },
                &ctx,
            )
            .unwrap();
            tx.commit().unwrap();
            reply
        };
        let StreamReply::Join {
            consumer_id, epoch, ..
        } = reply
        else {
            panic!("expected a join reply")
        };
        (
            dir,
            store,
            ConsumerIdentity {
                connection_id: "conn".into(),
                consumer_id,
                epoch,
            },
        )
    }

    fn enqueue(
        tx: &mpsc::Sender<Command>,
        op: StreamRequest,
    ) -> oneshot::Receiver<Result<WorkerReply, BrokerError>> {
        let (reply_tx, rx) = oneshot::channel();
        tx.try_send(Command {
            op,
            bytes: 0,
            reply: Some(reply_tx),
        })
        .unwrap();
        rx
    }

    fn fetch_request(identity: &ConsumerIdentity, group: &str) -> StreamRequest {
        StreamRequest::Fetch {
            name: "s".into(),
            group: group.into(),
            identity: identity.clone(),
            limits: FetchLimits {
                max_messages: 1,
                max_key_messages: 1,
                max_key_batches: 1,
                max_bytes: 1 << 20,
            },
        }
    }

    fn engine_parts() -> (
        EngineHandle<StreamDomain>,
        mpsc::Sender<Command>,
        mpsc::Receiver<Command>,
    ) {
        let (tx, rx) = mpsc::channel(64);
        let engine = EngineHandle::<StreamDomain>::new("Stream", tx.clone(), 1 << 20);
        (engine, tx, rx)
    }

    fn spawn_engine(
        store: Store,
        rx: mpsc::Receiver<Command>,
        engine: &EngineHandle<StreamDomain>,
    ) -> std::thread::JoinHandle<()> {
        crate::brokers::stream::durable::spawn(
            "stream-test",
            StreamDomain(1 << 20),
            store,
            rx,
            Vec::new(),
            engine,
        )
    }

    fn page_seqs(reply: WorkerReply) -> Vec<u64> {
        let StreamReply::Fetch(page) = reply.reply else {
            panic!("expected a fetch reply")
        };
        page.batches
            .iter()
            .flat_map(|batch| batch.messages.iter().map(|message| message.seq))
            .collect()
    }

    #[tokio::test]
    async fn grouped_fetches_share_bounded_commits() {
        let (_dir, store, identity) = prepare_group(40);
        let (engine, tx, rx) = engine_parts();
        let before = engine.stats().batches.load(std::sync::atomic::Ordering::Relaxed);
        let replies: Vec<_> = (0..40)
            .map(|_| enqueue(&tx, fetch_request(&identity, "g")))
            .collect();
        let shutdown = enqueue(&tx, StreamRequest::Shutdown);
        let writer = spawn_engine(store, rx, &engine);

        let mut seqs = Vec::new();
        for reply in replies {
            seqs.extend(page_seqs(reply.await.unwrap().unwrap()));
        }
        shutdown.await.unwrap().unwrap();
        writer.join().unwrap();

        let after = engine.stats().batches.load(std::sync::atomic::Ordering::Relaxed);
        assert_eq!(after - before, 3, "40 fetches must commit as 16+16+8");
        seqs.sort_unstable();
        assert_eq!(seqs, (1..=40).collect::<Vec<u64>>());
    }

    #[tokio::test]
    async fn grouped_fetch_errors_stay_isolated() {
        let (_dir, store, identity) = prepare_group(2);
        let (engine, tx, rx) = engine_parts();
        let before = engine.stats().batches.load(std::sync::atomic::Ordering::Relaxed);
        let first = enqueue(&tx, fetch_request(&identity, "g"));
        let invalid = enqueue(&tx, fetch_request(&identity, "missing"));
        let second = enqueue(&tx, fetch_request(&identity, "g"));
        let shutdown = enqueue(&tx, StreamRequest::Shutdown);
        let writer = spawn_engine(store, rx, &engine);

        let first = first.await.unwrap().unwrap();
        let invalid = invalid.await.unwrap();
        let second = second.await.unwrap().unwrap();
        shutdown.await.unwrap().unwrap();
        writer.join().unwrap();

        assert!(invalid.is_err(), "the unknown group must fail");
        assert_eq!(page_seqs(first), vec![1]);
        assert_eq!(page_seqs(second), vec![2]);
        let after = engine.stats().batches.load(std::sync::atomic::Ordering::Relaxed);
        assert_eq!(after - before, 1, "all three fetches share one transaction");
    }
}
