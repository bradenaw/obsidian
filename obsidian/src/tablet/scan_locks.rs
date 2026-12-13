use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Mutex;

use obsidian_common::Key;
use obsidian_common::KeyspaceId;
use obsidian_common::Range;
use obsidian_common::Timestamp;
use obsidian_common::Txid;

/// ScanLocks resolves one very specific race. For gets and writes, we can rely just on key locks
/// to serialize everything we might need. For scans specifically, there's a race between scan
/// and cleanup_pending_key. cleanup_pending_key upgrades a pending record into a real one by
/// removing and re-adding. This is non-transactional, so without ScanLocks it's possible for a
/// scan to see neither the pending record nor the real record.
///
/// e.g.
/// scan_page                                    cleanup_pending_key
/// ------------------------------------------------------------------------------------------------
/// scan real records
///                                              remove pending record
///                                              add real record
/// scan pending records
///
/// In order to resolve this, ScanLocks is used for scans to find concurrent cleanups.
pub(crate) struct ScanLocks {
    inner: Mutex<ScanLocksInner>,
}

impl ScanLocks {
    pub fn new() -> Self {
        ScanLocks {
            inner: Mutex::new(ScanLocksInner {
                next_seq: 0,
                scans: BTreeSet::new(),
                cleanups: BTreeMap::new(),
            }),
        }
    }

    /// Must be acquired by scans before reading any records.
    pub fn scan(&self) -> ScanGuard<'_> {
        let mut inner = self.inner.lock().unwrap();
        let seq = inner.next_seq();
        inner.scans.insert(seq);

        ScanGuard {
            inner: Some(OngoingScanGuard { parent: self, seq }),
        }
    }

    /// Notes that the given transaction cleaned up these keys, meaning that a concurrent scan may
    /// observe neither the pending records nor the upgraded records.
    pub fn cleanup(&self, txid: Txid, ts: Timestamp, keys: BTreeSet<Key>) {
        let mut inner = self.inner.lock().unwrap();
        let seq = inner.next_seq();
        if inner.scans.is_empty() {
            return;
        }
        inner.cleanups.insert(seq, (txid, ts, keys));
    }
}

struct ScanLocksInner {
    // Used to vend sequence numbers for operations so we can keep them in order.
    next_seq: usize,

    // Keys in both are sequence numbers.
    //
    // There are never any cleanups with a sequence number lower than the lowest scan, because that
    // means they need to be woken up already.
    scans: BTreeSet<usize>,
    cleanups: BTreeMap<usize, (Txid, Timestamp, BTreeSet<Key>)>,
}

impl ScanLocksInner {
    fn next_seq(&mut self) -> usize {
        let seq = self.next_seq;
        self.next_seq += 1;
        seq
    }

    fn advance(&mut self) {
        let lowest_scan_seq = self.scans.first().copied().unwrap_or(usize::MAX);
        while let Some(entry) = self.cleanups.first_entry() {
            let cleanup_seq = *entry.key();
            if cleanup_seq >= lowest_scan_seq {
                break;
            }
            entry.remove();
        }
    }
}

pub(crate) struct ScanGuard<'a> {
    // Some until consumed through finish().
    inner: Option<OngoingScanGuard<'a>>,
}

struct OngoingScanGuard<'a> {
    parent: &'a ScanLocks,
    seq: usize,
}

impl<'a> ScanGuard<'a> {
    /// At the end of the scan, look for conflicts with concurrent cleanups that may not have been
    /// invisible both to the main keyspace read and the pending keyspace read.
    pub fn finish(
        mut self,
        snapshot_ts: Timestamp,
        keyspace_id: KeyspaceId,
        range: Range<&[u8]>,
    ) -> Option<Txid> {
        // Safe to unwrap because this consumes `self`.
        let inner = self.inner.take().unwrap();
        let mut parent_inner = inner.parent.inner.lock().unwrap();
        let mut maybe_conflict = None;
        // This linear search is possibly slow but it's bounded by the number of keys that can be
        // cleaned up concurrently with a scan, which means this set is likely relatively small.
        // Could be accelerated by indexing cleanups by key, since probably most concurrent cleanups
        // are not in the key range that we scanned.
        for (_, (txid, prepare_ts, keys)) in parent_inner.cleanups.range(inner.seq..) {
            if *prepare_ts > snapshot_ts {
                // Can't possibly conflict because the transaction was committed at a higher
                // timestamp than the read.
                continue;
            }
            if keys.iter().any(|(other_keyspace_id, key_bytes)| {
                keyspace_id == *other_keyspace_id && range.contains(key_bytes)
            }) {
                maybe_conflict = Some(*txid);
                break;
            }
        }
        parent_inner.scans.remove(&inner.seq);
        parent_inner.advance();

        maybe_conflict
    }
}

impl<'a> Drop for ScanGuard<'a> {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.take() {
            let mut parent_inner = inner.parent.inner.lock().unwrap();
            parent_inner.scans.remove(&inner.seq);
            parent_inner.advance();
        }
    }
}

pub(crate) struct CleanupGuard<'a> {
    parent: &'a ScanLocks,
    seq: usize,
}

impl<'a> Drop for CleanupGuard<'a> {
    fn drop(&mut self) {
        self.parent.inner.lock().unwrap().cleanups.remove(&self.seq);
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::Arc;

    use obsidian_common::Bound;
    use obsidian_common::ColoGroupId;
    use obsidian_common::KeyspaceId;
    use obsidian_common::Range;
    use obsidian_common::ShardId;
    use obsidian_common::Timestamp;
    use obsidian_common::Txid;

    use crate::tablet::scan_locks::ScanLocks;

    #[tokio::test]
    async fn test_scan_locks() {
        let scan_locks = Arc::new(ScanLocks::new());
        let scan_guard_0 = scan_locks.scan();
        let scan_guard_1 = scan_locks.scan();
        let scan_guard_2 = scan_locks.scan();

        let keyspace_id = KeyspaceId(ColoGroupId(1), 1);
        let txid = Txid::new(ShardId(1));
        let before_commit_ts = Timestamp(4);
        let commit_ts = Timestamp(5);
        scan_locks.cleanup(
            txid,
            commit_ts,
            BTreeSet::from([(keyspace_id, b"b".to_vec())]),
        );

        // Range does not include the cleanup key, so does not get a conflict.
        assert_eq!(
            scan_guard_0.finish(
                commit_ts,
                keyspace_id,
                Range {
                    lower: Bound::BeforeAll,
                    upper: Bound::Before(b"b"),
                }
            ),
            None
        );
        // Range includes the cleanup key, so gets a conflict.
        assert_eq!(
            scan_guard_1.finish(
                commit_ts,
                keyspace_id,
                Range {
                    lower: Bound::BeforeAll,
                    upper: Bound::After(b"b"),
                }
            ),
            Some(txid)
        );
        // Range includes the cleanup key, but at a snapshot before the commit, so does not get a
        // conflict.
        assert_eq!(
            scan_guard_2.finish(
                before_commit_ts,
                keyspace_id,
                Range {
                    lower: Bound::BeforeAll,
                    upper: Bound::After(b"b"),
                }
            ),
            None,
        );
        // Started after the cleanup, so does not get a conflict.
        assert_eq!(
            scan_locks.scan().finish(
                commit_ts,
                keyspace_id,
                Range {
                    lower: Bound::BeforeAll,
                    upper: Bound::After(b"b"),
                }
            ),
            None,
        );
    }
}
