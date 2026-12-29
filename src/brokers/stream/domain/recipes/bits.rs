//! Sparse confirmations of original sequences beyond the discovery watermark.
//! Each command reads a block once and writes each changed block once.
use super::*;
use std::collections::btree_map::{BTreeMap, Entry};

pub(super) const WINDOW: u64 = 65_536;
const BLOCK: u64 = 16_384;
const BYTES: usize = (BLOCK / 8) as usize;

#[derive(Default)]
struct Block {
    bits: Vec<u8>,
    last_added: Option<u64>,
}

#[derive(Default)]
pub(super) struct Marks(BTreeMap<u64, Block>);

impl Marks {
    fn block(
        &mut self,
        conn: &Connection,
        epoch: &EpochRow,
        seq: u64,
    ) -> R<(&mut Block, usize, u8)> {
        let number = seq / BLOCK;
        let block = match self.0.entry(number) {
            Entry::Occupied(slot) => slot.into_mut(),
            Entry::Vacant(slot) => {
                let bits = query_one(
                    conn,
                    "SELECT bits FROM ack_blocks WHERE epoch_id=? AND block=?",
                    params![epoch.id, number as i64],
                    |r| r.get::<_, Vec<u8>>(0),
                )
                .optional()?;
                if bits.as_ref().is_some_and(|b| b.len() != BYTES) {
                    return Err(CmdError::Fatal(BrokerError::storage(
                        "Corrupt storage: invalid ACK block",
                    )));
                }
                slot.insert(Block {
                    bits: bits.unwrap_or_default(),
                    last_added: None,
                })
            }
        };
        Ok((block, ((seq % BLOCK) / 8) as usize, 1 << (seq % 8)))
    }

    pub fn has(&mut self, conn: &Connection, epoch: &EpochRow, seq: u64) -> R<bool> {
        if seq.saturating_sub(epoch.scanned_seq) > WINDOW {
            return Ok(false);
        }
        let (block, byte, mask) = self.block(conn, epoch, seq)?;
        Ok(!block.bits.is_empty() && block.bits[byte] & mask != 0)
    }

    pub fn mark(&mut self, conn: &Connection, epoch: &EpochRow, seq: u64) -> R<()> {
        let (block, byte, mask) = self.block(conn, epoch, seq)?;
        if block.bits.is_empty() {
            block.bits.resize(BYTES, 0);
        }
        block.bits[byte] |= mask;
        block.last_added = Some(seq.max(block.last_added.unwrap_or(0)));
        Ok(())
    }

    pub fn flush(self, conn: &Connection, epoch: &EpochRow) -> R<()> {
        for (number, block) in self.0 {
            if let Some(last) = block.last_added {
                exec(
                    conn,
                    "INSERT INTO ack_blocks(epoch_id,stream_id,block,bits,last_seq) VALUES(?,?,?,?,?)
                    ON CONFLICT(epoch_id,block) DO UPDATE SET bits=excluded.bits,
                        last_seq=MAX(last_seq,excluded.last_seq)",
                    params![epoch.id, epoch.stream_id, number as i64, block.bits, encode_u64(last)],
                )?;
            }
        }
        Ok(())
    }
}

pub(super) fn retire(conn: &Connection, epoch: &EpochRow, scanned: u64, tail: u64) -> R<()> {
    if scanned / BLOCK != epoch.scanned_seq / BLOCK || scanned == tail {
        exec(
            conn,
            "DELETE FROM ack_blocks WHERE epoch_id=? AND last_seq<=?",
            params![epoch.id, encode_u64(scanned)],
        )?;
    }
    Ok(())
}
