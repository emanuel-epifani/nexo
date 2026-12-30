//! Writer side of the stream broker: every change to the database happens
//! here, on the durable engine's thread.
//!
//! A batch folds into one block per stream and one progress row per group, so
//! the cost of a commit does not grow with the number of events or acks in it.

use std::collections::{HashMap, VecDeque};
use std::ops::Range;
use std::sync::Arc;

use rusqlite::Connection;

use crate::brokers::durable::{CmdError, Domain, Item, R, ReplyTx};
use crate::brokers::stream::domain::block::{Block, BlockBuilder};
use crate::brokers::stream::domain::catalog::{Catalog, Stream};
use crate::brokers::stream::domain::definition::{StreamConfig, StreamDefinition};
use crate::brokers::stream::domain::group::Group;
use crate::brokers::stream::domain::log::{BlockCache, Log, LogPosition, Reader};
use crate::brokers::stream::domain::message::PubItem;
use crate::brokers::stream::domain::progress;
use crate::brokers::stream::domain::storage::{self, Expired};
use crate::brokers::{BrokerError, ProvisionOutcome, ProvisionResult, config_conflict_error};

pub enum StreamRequest {
    CreateStream {
        name: String,
        config: StreamConfig,
    },
    DeleteStream {
        name: String,
    },
    CreateGroup {
        stream: String,
        name: String,
    },
    Publish {
        stream: Arc<Stream>,
        items: Vec<PubItem>,
    },
    /// Persist what a group resolved in memory. `epoch` is the one the caller
    /// acted on: if it is gone, so is the caller's change.
    Save {
        group: Arc<Group>,
        epoch: [u8; 16],
    },
    Retain,
    Shutdown,
}

pub enum StreamReply {
    Done,
    Provisioned(ProvisionResult<StreamDefinition>),
    Published(Range<u64>),
}

type Command = crate::brokers::durable::Command<StreamDomain>;
type Outcome = Result<StreamReply, BrokerError>;
type Reply = Option<ReplyTx<StreamReply>>;

/// Delete one slice of a stream's expired blocks.
pub struct Reclaim(pub i64);

/// All publishes and saves of one batch.
#[derive(Default)]
pub struct Run {
    replies: Vec<Reply>,
    publishes: Vec<PublishRun>,
    saves: Vec<SaveRun>,
}

struct PublishRun {
    stream: Arc<Stream>,
    /// `(reply index, items)`
    commands: Vec<(usize, Vec<PubItem>)>,
}

struct SaveRun {
    group: Arc<Group>,
    /// `(reply index, epoch)`
    commands: Vec<(usize, [u8; 16])>,
}

/// What a commit makes visible.
#[derive(Default)]
pub struct Effects {
    created: Option<Arc<Stream>>,
    deleted: Option<Arc<Stream>>,
    created_group: Option<(Arc<Stream>, i64, String)>,
    published: Vec<(Arc<Stream>, Vec<Arc<Block>>, u64)>,
    expired: Vec<(Arc<Stream>, Expired)>,
    saved: Vec<SavedGroup>,
    reclaim: Vec<i64>,
}

/// A group whose memory is ahead of the disk until the commit lands. Dropped
/// before that, it goes back to the last committed state.
struct SavedGroup(Option<Arc<Group>>);

impl SavedGroup {
    fn new(group: &Arc<Group>) -> Self {
        Self(Some(Arc::clone(group)))
    }

    fn committed(mut self) {
        self.0 = None;
    }
}

impl Drop for SavedGroup {
    fn drop(&mut self) {
        if let Some(group) = &self.0 {
            group.unload();
        }
    }
}

pub struct StreamDomain {
    pub catalog: Arc<Catalog>,
    pub cache: Arc<BlockCache>,
    pub reader: Reader,
}

impl StreamDomain {
    pub fn log(&self, stream: i64, position: LogPosition) -> Log {
        Log::new(
            stream,
            position,
            Arc::clone(&self.cache),
            self.reader.clone(),
        )
    }

    fn create_stream(
        &self,
        conn: &Connection,
        name: &str,
        config: &StreamConfig,
    ) -> R<(StreamReply, Effects)> {
        let mut effects = Effects::default();
        let mut outcome = ProvisionOutcome::Unchanged;
        if let Some(existing) = self.catalog.get(name) {
            if existing.config != *config {
                return Err(CmdError::Expected(config_conflict_error(
                    "stream",
                    name,
                    config.to_json(),
                    existing.config.to_json(),
                )));
            }
        } else {
            let id = storage::insert_stream(conn, name, config)?;
            let log = self.log(id, LogPosition::default());
            let stream = Stream::new(name.to_string(), config.clone(), log);
            effects.created = Some(Arc::new(stream));
            outcome = ProvisionOutcome::Created;
        }
        let definition = StreamDefinition {
            name: name.to_string(),
            config: config.clone(),
        };
        let result = ProvisionResult {
            outcome,
            definition,
        };
        Ok((StreamReply::Provisioned(result), effects))
    }

    fn delete_stream(&self, conn: &Connection, name: &str) -> R<(StreamReply, Effects)> {
        let mut effects = Effects::default();
        if let Some(stream) = self.catalog.get(name) {
            storage::delete_stream(conn, stream.log.stream_id)?;
            effects.reclaim.push(stream.log.stream_id);
            effects.deleted = Some(Arc::clone(&stream));
        }
        Ok((StreamReply::Done, effects))
    }

    fn create_group(
        &self,
        conn: &Connection,
        stream: &str,
        name: &str,
    ) -> R<(StreamReply, Effects)> {
        let mut effects = Effects::default();
        let stream = self
            .catalog
            .get(stream)
            .ok_or_else(|| stream_not_found(stream))?;
        if !stream.groups.contains_key(name) {
            let retained_after = stream.log.retained_after();
            let id = progress::insert_group(conn, stream.log.stream_id, name, retained_after)?;
            effects.created_group = Some((Arc::clone(&stream), id, name.to_string()));
        }
        Ok((StreamReply::Done, effects))
    }

    fn is_live(&self, stream: &Arc<Stream>) -> bool {
        let current = self.catalog.get(&stream.name);
        current.is_some_and(|current| Arc::ptr_eq(&current, stream))
    }

    fn publish(
        &self,
        conn: &Connection,
        run: PublishRun,
        now_ms: u64,
        effects: &mut Effects,
        outcomes: &mut [Outcome],
    ) -> R<()> {
        let PublishRun { stream, commands } = run;
        if !self.is_live(&stream) {
            for (reply, _) in commands {
                outcomes[reply] = Err(stream_not_found(&stream.name).into_error());
            }
            return Ok(());
        }
        let mut next_seq = stream.log.last_seq() + 1;
        let mut builder = BlockBuilder::default();
        let mut blocks = Vec::new();
        let mut logical_bytes = 0;
        let mut flush = |builder: &mut BlockBuilder, next_seq: u64| -> R<()> {
            if builder.events == 0 {
                return Ok(());
            }
            let full = std::mem::take(builder);
            let first_seq = next_seq - full.events;
            storage::insert_block(conn, stream.log.stream_id, first_seq, now_ms, &full)?;
            logical_bytes += full.logical_bytes;
            let block = Block::decode(first_seq, now_ms, full.keys.into(), full.payloads.into());
            blocks.push(Arc::new(block.map_err(CmdError::Fatal)?));
            Ok(())
        };
        for (reply, items) in commands {
            let first_seq = next_seq;
            for item in &items {
                builder.push(item);
                next_seq += 1;
                if builder.is_full() {
                    flush(&mut builder, next_seq)?;
                }
            }
            outcomes[reply] = Ok(StreamReply::Published(first_seq..next_seq));
        }
        flush(&mut builder, next_seq)?;
        effects.published.push((stream, blocks, logical_bytes));
        Ok(())
    }

    fn save(
        &self,
        conn: &Connection,
        run: SaveRun,
        effects: &mut Effects,
        outcomes: &mut [Outcome],
    ) -> R<()> {
        let SaveRun { group, commands } = run;
        let guard = SavedGroup::new(&group);
        let current = group.with_loaded(|delivery| (delivery.epoch(), delivery.take_snapshot()));
        let mut current_epoch = None;
        if let Some((epoch, snapshot)) = current
            && progress::save(conn, group.id, snapshot)?
        {
            current_epoch = Some(epoch);
        }
        for (reply, epoch) in commands {
            if current_epoch != Some(epoch) {
                outcomes[reply] = Err(BrokerError::fenced());
            }
        }
        effects.saved.push(guard);
        Ok(())
    }

    fn retain(&self, conn: &Connection, now_ms: u64) -> R<Effects> {
        let mut effects = Effects::default();
        for stream in self.catalog.iter() {
            let id = stream.log.stream_id;
            let position = stream.log.position();
            let expired = storage::find_expired(conn, id, &stream.config, position, now_ms)?;
            let Some(expired) = expired else { continue };
            storage::set_retained_after(conn, id, expired.through)?;
            // Every group moves its heads past the boundary now: once the
            // blocks are gone, a head among them could not be found again.
            for group in &stream.groups {
                effects.saved.push(SavedGroup::new(&group));
                let snapshot = group.with_blocking(|delivery| {
                    delivery.expire_through(expired.through);
                    delivery.take_snapshot()
                })?;
                progress::save(conn, group.id, snapshot)?;
            }
            effects.expired.push((Arc::clone(&stream), expired));
            effects.reclaim.push(id);
        }
        Ok(effects)
    }
}

impl Domain for StreamDomain {
    type Request = StreamRequest;
    type Reply = StreamReply;
    type Continuation = Reclaim;
    type Run = Run;
    type Effects = Effects;
    type Ctx = u64;
    type Watches = ();

    fn make_ctx(&self, now_ms: u64) -> u64 {
        now_ms
    }

    fn merge_effects(into: &mut Effects, from: Effects) {
        into.created = from.created.or(into.created.take());
        into.deleted = from.deleted.or(into.deleted.take());
        into.created_group = from.created_group.or(into.created_group.take());
        into.published.extend(from.published);
        into.expired.extend(from.expired);
        into.saved.extend(from.saved);
        into.reclaim.extend(from.reclaim);
    }

    /// Whatever changes the catalog ends its batch, so the next batch finds
    /// the catalog up to date.
    fn is_barrier(request: &StreamRequest) -> bool {
        !matches!(
            request,
            StreamRequest::Publish { .. } | StreamRequest::Save { .. }
        )
    }

    fn is_shutdown(request: &StreamRequest) -> bool {
        matches!(request, StreamRequest::Shutdown)
    }

    fn execute(
        &self,
        conn: &Connection,
        request: &StreamRequest,
        now_ms: &u64,
    ) -> R<(StreamReply, Effects)> {
        match request {
            StreamRequest::CreateStream { name, config } => self.create_stream(conn, name, config),
            StreamRequest::DeleteStream { name } => self.delete_stream(conn, name),
            StreamRequest::CreateGroup { stream, name } => self.create_group(conn, stream, name),
            StreamRequest::Retain => Ok((StreamReply::Done, self.retain(conn, *now_ms)?)),
            StreamRequest::Shutdown => Ok((StreamReply::Done, Effects::default())),
            StreamRequest::Publish { .. } | StreamRequest::Save { .. } => {
                unreachable!("always merged into a run")
            }
        }
    }

    fn run_continuation(&self, conn: &Connection, reclaim: &Reclaim, _: &u64) -> R<Effects> {
        let mut effects = Effects::default();
        if storage::reclaim(conn, reclaim.0)? {
            effects.reclaim.push(reclaim.0);
        }
        Ok(effects)
    }

    fn merge_runs(&self, batch: Vec<Item<Self>>) -> Vec<Item<Self>> {
        let mut run = Run::default();
        let mut streams: HashMap<i64, usize> = HashMap::new();
        let mut groups: HashMap<i64, usize> = HashMap::new();
        let mut others = Vec::new();
        for item in batch {
            let Item::Cmd(Command { op, bytes, reply }) = item else {
                others.push(item);
                continue;
            };
            let index = run.replies.len();
            match op {
                StreamRequest::Publish { stream, items } => {
                    let at = *streams.entry(stream.log.stream_id).or_insert_with(|| {
                        run.publishes.push(PublishRun {
                            stream,
                            commands: Vec::new(),
                        });
                        run.publishes.len() - 1
                    });
                    run.publishes[at].commands.push((index, items));
                }
                StreamRequest::Save { group, epoch } => {
                    let at = *groups.entry(group.id).or_insert_with(|| {
                        run.saves.push(SaveRun {
                            group,
                            commands: Vec::new(),
                        });
                        run.saves.len() - 1
                    });
                    run.saves[at].commands.push((index, epoch));
                }
                op => {
                    others.push(Item::Cmd(Command { op, bytes, reply }));
                    continue;
                }
            }
            run.replies.push(reply);
        }
        if !run.replies.is_empty() {
            // At most one other command exists, the barrier that ended the
            // batch: it must see the work submitted before it.
            others.insert(0, Item::Run(run));
        }
        others
    }

    fn take_replies(run: &mut Run) -> Vec<Reply> {
        std::mem::take(&mut run.replies)
    }

    fn execute_run(&self, conn: &Connection, run: Run, now_ms: &u64) -> R<(Vec<Outcome>, Effects)> {
        let mut effects = Effects::default();
        let publishes = run.publishes.iter().map(|run| run.commands.len());
        let saves = run.saves.iter().map(|run| run.commands.len());
        let commands = publishes.chain(saves).sum();
        let mut outcomes: Vec<Outcome> = (0..commands).map(|_| Ok(StreamReply::Done)).collect();
        for publish in run.publishes {
            self.publish(conn, publish, *now_ms, &mut effects, &mut outcomes)?;
        }
        for save in run.saves {
            self.save(conn, save, &mut effects, &mut outcomes)?;
        }
        Ok((outcomes, effects))
    }

    fn apply_effects(&self, _: &(), effects: Effects, followups: &mut VecDeque<Reclaim>) {
        if let Some(stream) = effects.created {
            self.catalog.insert(stream.name.clone(), stream);
        }
        if let Some((stream, id, name)) = effects.created_group {
            stream.add_group(id, name);
        }
        for (stream, blocks, logical_bytes) in effects.published {
            stream.log.publish(blocks, logical_bytes);
        }
        for (stream, expired) in effects.expired {
            stream.log.expire(expired.through, expired.bytes);
            stream.groups.iter().for_each(|group| group.notify());
        }
        effects.saved.into_iter().for_each(SavedGroup::committed);
        if let Some(stream) = effects.deleted {
            self.catalog.remove(&stream.name);
            stream.groups.iter().for_each(|group| group.unload());
            stream.log.notify();
        }
        followups.extend(effects.reclaim.into_iter().map(Reclaim));
    }
}

fn stream_not_found(name: &str) -> CmdError {
    CmdError::Expected(BrokerError::not_found(format!("Stream '{name}' not found")))
}
