//! Rows holding what each consumer group has resolved.

use rusqlite::{Connection, OptionalExtension, params};

use crate::brokers::BrokerError;
use crate::brokers::durable::{CmdError, R, exec, query_one, query_vec};
use crate::brokers::stream::domain::block::decode_events;
use crate::brokers::stream::domain::delivery::{
    Delivery, Fault, Policy, Recovery, Saved, Snapshot,
};

pub fn insert_group(conn: &Connection, stream: i64, name: &str, watermark: u64) -> R<i64> {
    exec(
        conn,
        "INSERT INTO groups(stream, name, watermark, heads) VALUES (?1, ?2, ?3, x'')",
        params![stream, name, watermark as i64],
    )?;
    Ok(conn.last_insert_rowid())
}

/// Returns false when the group no longer exists.
pub fn save(conn: &Connection, group: i64, mut snapshot: Snapshot) -> R<bool> {
    snapshot.heads.sort_unstable();
    let updated = exec(
        conn,
        "UPDATE groups SET watermark = ?2, heads = ?3 WHERE id = ?1",
        params![
            group,
            snapshot.watermark as i64,
            encode_seqs(&snapshot.heads)
        ],
    )?;
    if updated == 0 {
        return Ok(false);
    }
    for id in snapshot.resolved_faults {
        exec(
            conn,
            "DELETE FROM faults WHERE group_id = ?1 AND id = ?2",
            params![group, id as i64],
        )?;
    }
    for fault in snapshot.changed_faults {
        exec(
            conn,
            "INSERT OR REPLACE INTO faults(group_id, id, failures, listed_through, parked, pending)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                group,
                fault.id as i64,
                fault.failures,
                fault.listed_through as i64,
                encode_seqs(&fault.parked),
                encode_seqs(&fault.pending),
            ],
        )?;
    }
    Ok(true)
}

/// Rebuild a group's delivery state; `None` when the group does not exist.
pub fn load(
    conn: &Connection,
    stream: i64,
    group: i64,
    policy: Policy,
    retained_after: u64,
) -> R<Option<Delivery>> {
    let Some(saved) = load_saved(conn, group)? else {
        return Ok(None);
    };
    let mut recovery = Recovery::new(policy, retained_after, saved);
    if let Some(first) = recovery.next_seq() {
        // `events` precedes `payloads` in the row, so payloads stay unread.
        let mut statement = conn.prepare_cached(
            "SELECT first_seq, events FROM blocks
             WHERE stream = ?1 AND first_seq >=
                 (SELECT MAX(first_seq) FROM blocks WHERE stream = ?1 AND first_seq <= ?2)
             ORDER BY first_seq",
        )?;
        let mut rows = statement.query(params![stream, first as i64])?;
        while recovery.next_seq().is_some() {
            let row = rows
                .next()?
                .ok_or_else(|| corrupt("stream events are missing"))?;
            let first_seq = row.get::<_, i64>(0)? as u64;
            let events = decode_events(first_seq, row.get_ref(1)?.as_blob().map_err(corrupt)?);
            recovery.replay(&events.map_err(CmdError::Fatal)?);
        }
    }
    Ok(Some(recovery.finish()))
}

fn load_saved(conn: &Connection, group: i64) -> R<Option<Saved>> {
    let row = query_one(
        conn,
        "SELECT watermark, heads FROM groups WHERE id = ?1",
        [group],
        |r| Ok((r.get::<_, i64>(0)?, r.get::<_, Vec<u8>>(1)?)),
    )
    .optional()?;
    let Some((watermark, heads)) = row else {
        return Ok(None);
    };
    let faults = query_vec(
        conn,
        "SELECT id, failures, listed_through, parked, pending FROM faults WHERE group_id = ?1",
        [group],
        |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, Vec<u8>>(3)?,
                r.get::<_, Vec<u8>>(4)?,
            ))
        },
        "Cannot load group faults",
    )?;
    let faults = faults
        .into_iter()
        .map(|(id, failures, listed_through, parked, pending)| {
            Ok(Fault {
                id: id as u64,
                failures,
                listed_through: listed_through as u64,
                parked: decode_seqs(&parked)?,
                pending: decode_seqs(&pending)?,
            })
        });
    Ok(Some(Saved {
        watermark: watermark as u64,
        heads: decode_seqs(&heads)?,
        faults: faults.collect::<R<_>>()?,
    }))
}

/// Ascending sequences as LEB128 distances: usually one or two bytes each.
fn encode_seqs(seqs: &[u64]) -> Vec<u8> {
    let mut out = Vec::with_capacity(seqs.len() * 2);
    let mut previous = 0;
    for seq in seqs {
        let mut distance = seq - previous;
        previous = *seq;
        while distance >= 0x80 {
            out.push(distance as u8 | 0x80);
            distance >>= 7;
        }
        out.push(distance as u8);
    }
    out
}

fn decode_seqs(bytes: &[u8]) -> R<Vec<u64>> {
    let mut seqs = Vec::with_capacity(bytes.len());
    let (mut seq, mut distance, mut shift) = (0u64, 0u64, 0u32);
    for byte in bytes {
        let bits = u64::from(byte & 0x7F);
        if shift > 63 || (bits << shift) >> shift != bits {
            return Err(corrupt("sequence list overflows"));
        }
        distance |= bits << shift;
        shift += 7;
        if byte & 0x80 == 0 {
            seq = seq
                .checked_add(distance)
                .ok_or_else(|| corrupt("sequence list overflows"))?;
            seqs.push(seq);
            (distance, shift) = (0, 0);
        }
    }
    if shift != 0 {
        return Err(corrupt("truncated sequence list"));
    }
    Ok(seqs)
}

fn corrupt(what: impl std::fmt::Display) -> CmdError {
    CmdError::Fatal(BrokerError::storage(format!("Corrupt storage: {what}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seq_lists_round_trip() {
        let lists: [&[u64]; 4] = [
            &[],
            &[0, 1, 2, 130, 131],
            &[127, 128, 16_511, 16_512],
            &[1, u64::from(u32::MAX), u64::MAX - 1, u64::MAX],
        ];
        for seqs in lists {
            assert_eq!(decode_seqs(&encode_seqs(seqs)).unwrap(), seqs);
        }
        assert_eq!(encode_seqs(&[1000, 1001, 1002]).len(), 4);
    }

    #[test]
    fn malformed_seq_lists_are_rejected() {
        assert!(decode_seqs(&[0x80]).is_err(), "truncated");
        assert!(decode_seqs(&[0xFF; 11]).is_err(), "too long");
        let mut past_the_end = encode_seqs(&[u64::MAX]);
        past_the_end.push(1);
        assert!(decode_seqs(&past_the_end).is_err(), "overflow");
    }
}
