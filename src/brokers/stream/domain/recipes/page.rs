//! Only first-attempt originals can live here. Discovery serializes grants
//! inside the writer transaction. The per-epoch bound keeps the cost of
//! checking for a held key independent of the number of registered keys.
use super::*;
use crate::brokers::stream::domain::message::ConsumerIdentity;
use std::collections::{HashMap, HashSet};

pub(super) const MAX_PAGES: usize = 8;
pub(super) const MAX_KEYS: usize = 128;
pub(super) const MAX_EVENTS: usize = 1024;

pub(super) struct Entry {
    pub key: i64,
    pub first: u64,
    pub logical: i64,
    pub receipt: [u8; 16],
    pub seqs: Vec<u64>,
}

fn invalid() -> CmdError {
    CmdError::Fatal(BrokerError::storage(
        "Corrupt storage: invalid stream lease page",
    ))
}

// All integers are big-endian. The count bounds the variable-length seq
// list. Head and tail are derived, never persisted a second time per key.
fn encode(entries: &[Entry]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(entries.len() * 64);
    for entry in entries {
        bytes.extend(entry.key.to_be_bytes());
        bytes.extend(entry.first.to_be_bytes());
        bytes.extend(entry.logical.to_be_bytes());
        bytes.extend((entry.seqs.len() as u64).to_be_bytes());
        bytes.extend(entry.receipt);
        for seq in &entry.seqs {
            bytes.extend(seq.to_be_bytes());
        }
    }
    bytes
}

fn decode(mut bytes: &[u8]) -> R<Vec<Entry>> {
    use bytes::Buf;
    let mut entries = Vec::new();
    let mut remaining = MAX_EVENTS;
    let mut keys = HashSet::new();
    let mut receipts = HashSet::new();
    if bytes.is_empty() {
        return Err(invalid());
    }
    while !bytes.is_empty() {
        if bytes.len() < 48 || entries.len() == MAX_KEYS {
            return Err(invalid());
        }
        let key = bytes.get_i64();
        let first = bytes.get_u64();
        let logical = bytes.get_i64();
        let count = usize::try_from(bytes.get_u64()).map_err(|_| invalid())?;
        let mut receipt = [0; 16];
        bytes.copy_to_slice(&mut receipt);
        if key <= 0
            || first == 0
            || logical <= 0
            || count == 0
            || count > remaining
            || bytes.len() < count * 8
            || first.checked_add(count as u64 - 1).is_none()
            || !keys.insert(key)
            || !receipts.insert(receipt)
        {
            return Err(invalid());
        }
        let mut seqs = Vec::with_capacity(count);
        for _ in 0..count {
            let seq = bytes.get_u64();
            if seq <= seqs.last().copied().unwrap_or(0) {
                return Err(invalid());
            }
            seqs.push(seq);
        }
        remaining -= count;
        entries.push(Entry {
            key,
            first,
            logical,
            receipt,
            seqs,
        });
    }
    Ok(entries)
}

fn min_head(entries: &[Entry]) -> R<[u8; 8]> {
    entries
        .iter()
        .filter_map(|x| x.seqs.first())
        .min()
        .copied()
        .map(encode_u64)
        .ok_or_else(invalid)
}

pub(super) fn insert(
    conn: &Connection,
    epoch: &EpochRow,
    identity: &ConsumerIdentity,
    deadline: i64,
    entries: &[Entry],
) -> R<()> {
    exec(
        conn,
        "INSERT INTO lease_pages(epoch_id,stream_id,owner,connection_id,deadline_ms,min_head,entries)
               VALUES (?,?,?,?,?,?,?)",
        params![
            epoch.id, epoch.stream_id, identity.consumer_id, identity.connection_id,
            deadline, min_head(entries)?, encode(entries)
        ],
    )?;
    Ok(())
}

pub(super) fn held(conn: &Connection, epoch: &EpochRow) -> R<(HashSet<i64>, usize)> {
    let mut keys = HashSet::new();
    if epoch.pending == 0 {
        return Ok((keys, 0));
    }
    let blobs = query_vec(
        conn,
        "SELECT entries FROM lease_pages WHERE epoch_id=? LIMIT ?",
        params![epoch.id, (MAX_PAGES + 1) as i64],
        |r| r.get::<_, Vec<u8>>(0),
        "Cannot read held keys",
    )?;
    if blobs.len() > MAX_PAGES {
        return Err(invalid());
    }
    for blob in &blobs {
        for entry in decode(blob)? {
            if !keys.insert(entry.key) {
                return Err(invalid());
            }
        }
    }
    Ok((keys, blobs.len()))
}

struct Page {
    id: i64,
    epoch: [u8; 16],
    stream: [u8; 16],
    owner: String,
    connection: String,
    deadline: i64,
    entries: Vec<u8>,
}

const COLUMNS: &str = "rowid,epoch_id,stream_id,owner,connection_id,deadline_ms,entries";

impl Page {
    fn read(r: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            id: r.get(0)?,
            epoch: r.get(1)?,
            stream: r.get(2)?,
            owner: r.get(3)?,
            connection: r.get(4)?,
            deadline: r.get(5)?,
            entries: r.get(6)?,
        })
    }

    fn save(&self, conn: &Connection, keep: &[Entry]) -> R<()> {
        if keep.is_empty() {
            exec(conn, "DELETE FROM lease_pages WHERE rowid=?", [self.id])?;
        } else {
            exec(
                conn,
                "UPDATE lease_pages SET min_head=?, entries=? WHERE rowid=?",
                params![min_head(keep)?, encode(keep), self.id],
            )?;
        }
        Ok(())
    }

    // Expansion only changes storage representation. The same receipt,
    // pending credits and attempt must survive until the normal transition.
    fn materialize(&self, conn: &Connection, entry: &Entry) -> R<()> {
        exec(
            conn,
            "INSERT INTO key_lanes(epoch_id,stream_id,key_id,cursor_pos,normal_seq,
                head_seq,head_pos,head_origin,state,attempts,ready_ticket,receipt,owner,
                connection_id,deadline_ms,lease_first_pos,lease_count,lease_bytes,lease_last_seq)
             VALUES(?1,?2,?3,?4,?5,?5,?6,0,2,1,0,?7,?8,?9,?10,?6,?11,?12,?13)",
            params![
                self.epoch,
                self.stream,
                entry.key,
                encode_u64(entry.first - 1),
                encode_u64(entry.seqs[0]),
                encode_u64(entry.first),
                entry.receipt,
                self.owner,
                self.connection,
                self.deadline,
                entry.seqs.len() as i64,
                entry.logical,
                encode_u64(*entry.seqs.last().ok_or_else(invalid)?)
            ],
        )?;
        Ok(())
    }
}

fn expand(conn: &Connection, predicate: &str, params: impl rusqlite::Params) -> R<bool> {
    let pages = query_vec(
        conn,
        &format!("SELECT {COLUMNS} FROM lease_pages WHERE {predicate} LIMIT {MAX_PAGES}"),
        params,
        Page::read,
        "Cannot load lease pages",
    )?;
    for page in &pages {
        for entry in decode(&page.entries)? {
            page.materialize(conn, &entry)?;
        }
        page.save(conn, &[])?;
    }
    Ok(pages.len() == MAX_PAGES)
}

pub(crate) fn sweep(conn: &Connection, until: i64) -> R<bool> {
    expand(conn, "deadline_ms<=? ORDER BY deadline_ms", [until])
}

pub(super) fn release_member(
    conn: &Connection,
    epoch: &EpochRow,
    owner: &str,
    connection: &str,
) -> R<()> {
    expand(
        conn,
        "epoch_id=? AND owner=? AND connection_id=?",
        params![epoch.id, owner, connection],
    )?;
    Ok(())
}

pub(super) fn retain(conn: &Connection, stream: &StreamRow, boundary: u64) -> R<bool> {
    expand(
        conn,
        "stream_id=? AND min_head<=?",
        params![stream.id, encode_u64(boundary)],
    )
}

// Extract only the receipts being updated. A partial checkpoint, release or
// retry delegates to the existing lane transition, leaving its siblings packed.
// The first update wins classification. Later updates see its result in order.
pub(super) fn take_updates(
    conn: &Connection,
    epoch: &EpochRow,
    identity: &ConsumerIdentity,
    updates: &[BatchUpdate],
    now: i64,
) -> R<HashMap<[u8; 16], Entry>> {
    let mut complete = HashMap::new();
    if epoch.pending == 0 {
        return Ok(complete);
    }
    let pages = query_vec(
        conn,
        &format!(
            "SELECT {COLUMNS} FROM lease_pages
        WHERE epoch_id=? AND owner=? AND connection_id=? AND deadline_ms>?"
        ),
        params![epoch.id, identity.consumer_id, identity.connection_id, now],
        Page::read,
        "Cannot locate lease pages",
    )?;
    if pages.is_empty() {
        return Ok(complete);
    }
    let mut requested: HashMap<_, _> = updates.iter().rev().map(|u| (u.receipt, u)).collect();
    for page in pages {
        let mut keep = Vec::new();
        let mut dirty = false;
        for entry in decode(&page.entries)? {
            if let Some(update) = requested.remove(&entry.receipt) {
                dirty = true;
                if update.disposition == BatchDisposition::Checkpoint
                    && update.completed as usize == entry.seqs.len()
                {
                    complete.insert(entry.receipt, entry);
                } else {
                    page.materialize(conn, &entry)?;
                }
            } else {
                keep.push(entry);
            }
        }
        if dirty {
            page.save(conn, &keep)?;
        }
        if requested.is_empty() {
            break;
        }
    }
    Ok(complete)
}

pub(super) fn confirm(
    conn: &Connection,
    epoch: &mut EpochRow,
    entry: Entry,
    marks: &mut bits::Marks,
) -> R<()> {
    let count = entry.seqs.len() as i64;
    if epoch.pending < count || epoch.pending_bytes < entry.logical {
        return Err(invalid());
    }
    epoch.pending -= count;
    epoch.pending_bytes -= entry.logical;
    let pos = entry.first + (count as u64 - 1);
    let last = *entry.seqs.last().ok_or_else(invalid)?;
    if last > epoch.scanned_seq {
        if last - epoch.scanned_seq <= bits::WINDOW {
            for seq in entry.seqs {
                if seq > epoch.scanned_seq {
                    marks.mark(conn, epoch, seq)?;
                }
            }
        } else {
            exec(
                conn,
                "INSERT INTO key_lanes(epoch_id,stream_id,key_id,cursor_pos,cursor_seq,
                    state,attempts,ready_ticket) VALUES(?,?,?,?,?,0,0,0)",
                params![
                    epoch.id,
                    epoch.stream_id,
                    entry.key,
                    encode_u64(pos),
                    encode_u64(last)
                ],
            )?;
        }
    } else if last < epoch.scanned_seq
        && let Some((next, seq)) = next_event_pos(conn, &epoch.stream_id, entry.key, pos)?
        && seq <= epoch.scanned_seq
    {
        // Another member crossed this key while it was leased.
        let ticket = take_ticket(epoch)?;
        exec(
            conn,
            "INSERT INTO key_lanes(epoch_id,stream_id,key_id,cursor_pos,normal_seq,
                head_seq,head_pos,head_origin,state,attempts,ready_ticket)
                VALUES(?1,?2,?3,?4,?5,?5,?6,0,1,0,?7)",
            params![
                epoch.id,
                epoch.stream_id,
                entry.key,
                encode_u64(pos),
                encode_u64(seq),
                encode_u64(next),
                ticket
            ],
        )?;
    }
    Ok(())
}
