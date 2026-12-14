use std::cmp::Reverse;
use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;

use tracing::instrument;

pub(crate) struct KeyLocks {
    buckets: Vec<tokio::sync::RwLock<()>>,
    random_state: RandomState,
}

impl KeyLocks {
    pub fn new(n_buckets: usize) -> Self {
        Self {
            buckets: (0..n_buckets)
                .map(|_| tokio::sync::RwLock::new(()))
                .collect(),
            random_state: RandomState::new(),
        }
    }

    #[instrument(skip_all, name = "KeyLocks::read_lock_all")]
    pub async fn read_lock_all<'a, 'b>(
        &'a self,
        read: impl Iterator<Item = &'b [u8]>,
    ) -> KeyLocksGuard<'a> {
        self.lock_all(read, std::iter::empty()).await
    }

    #[instrument(skip_all, name = "KeyLocks::read_lock")]
    pub async fn read_lock<'a>(&'a self, key: &[u8]) -> KeyLocksGuard<'a> {
        self.read_lock_all(std::iter::once(key)).await
    }

    #[instrument(skip_all, name = "KeyLocks::write_lock_all")]
    pub async fn write_lock_all<'a, 'b>(
        &'a self,
        write: impl Iterator<Item = &'b [u8]>,
    ) -> KeyLocksGuard<'a> {
        self.lock_all(std::iter::empty(), write).await
    }

    #[instrument(skip_all, name = "KeyLocks::write_lock")]
    pub async fn write_lock<'a>(&'a self, key: &[u8]) -> KeyLocksGuard<'a> {
        self.write_lock_all(std::iter::once(key)).await
    }

    #[instrument(skip_all, name = "KeyLocks::lock_all")]
    pub async fn lock_all<'a, 'b, 'c>(
        &'a self,
        read: impl Iterator<Item = &'b [u8]>,
        write: impl Iterator<Item = &'c [u8]>,
    ) -> KeyLocksGuard<'a> {
        let (n_reads, _) = read.size_hint();
        let (n_writes, _) = write.size_hint();

        let mut hashes = Vec::with_capacity(n_reads + n_writes);
        for key in read {
            hashes.push((self.hash(key), Reverse(false)));
        }
        for key in write {
            hashes.push((self.hash(key), Reverse(true)));
        }
        hashes.sort();
        hashes.dedup_by_key(|(hash, _)| *hash);

        // Acquire locks in sorted order to avoid deadlock.
        let mut read_guards = Vec::with_capacity(n_reads);
        let mut write_guards = Vec::with_capacity(n_writes);
        for (hash, Reverse(need_write)) in hashes {
            match need_write {
                true => {
                    write_guards.push(self.buckets[hash].write().await);
                }
                false => {
                    read_guards.push(self.buckets[hash].read().await);
                }
            }
        }

        KeyLocksGuard {
            read_guards,
            write_guards,
        }
    }

    fn hash(&self, key: &[u8]) -> usize {
        (self.random_state.hash_one(key) % (self.buckets.len() as u64)) as usize
    }
}

pub(crate) struct KeyLocksGuard<'a> {
    read_guards: Vec<tokio::sync::RwLockReadGuard<'a, ()>>,
    write_guards: Vec<tokio::sync::RwLockWriteGuard<'a, ()>>,
}
