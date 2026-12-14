use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::RwLock;

use async_stream::try_stream;
use async_trait::async_trait;
use futures::Stream;
use futures::StreamExt;
use obsidian_common::JournalSeq;
use tokio::sync::watch;

use crate::Journal;

pub struct MemJournal<E> {
    inner: RwLock<MemJournalInner<E>>,
    highest_seqno_send: watch::Sender<JournalSeq>,
    highest_seqno: watch::Receiver<JournalSeq>,
}

struct MemJournalInner<E> {
    entries: VecDeque<E>,
    offset: JournalSeq,
}

impl<E> MemJournal<E>
where
    E: Clone + Send + Sync + 'static,
{
    pub fn new() -> Self {
        let (highest_seqno_send, highest_seqno) = watch::channel(JournalSeq(0));
        Self {
            inner: RwLock::new(MemJournalInner {
                entries: VecDeque::new(),
                // Eslewhere assumes that JournalSeq(0) never exists.
                offset: JournalSeq(1),
            }),
            highest_seqno_send,
            highest_seqno,
        }
    }

    fn read_page(&self, first: JournalSeq) -> anyhow::Result<Vec<(JournalSeq, E)>> {
        let inner = self.inner.read().unwrap();
        inner.next_page(first)
    }
}

impl<E> MemJournalInner<E>
where
    E: Clone + Send + Sync + 'static,
{
    // It's inefficient to keep taking and releasing the locks so grab a whole page of entries while
    // we're here.
    fn next_page(&self, first: JournalSeq) -> anyhow::Result<Vec<(JournalSeq, E)>> {
        if first < self.offset {
            return Err(anyhow::anyhow!("fell behind"));
        }

        let mut results = vec![];
        let mut i = first;
        while results.len() < 50 {
            let offset = (i.0 - self.offset.0) as usize;
            if offset >= self.entries.len() {
                break;
            }
            results.push((i, self.entries[offset].clone()));
            i.0 += 1;
        }
        Ok(results)
    }
}

impl<E> Default for MemJournal<E>
where
    E: Clone + Send + Sync + 'static,
{
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl<E> Journal<E> for MemJournal<E>
where
    E: Clone + Send + Sync + 'static,
{
    async fn append(&self, entry: E) -> anyhow::Result<JournalSeq> {
        let mut inner = self.inner.write().unwrap();
        let seqno = JournalSeq(inner.offset.0 + (inner.entries.len() as u64));
        inner.entries.push_back(entry);
        let _ = self.highest_seqno_send.send(seqno);
        Ok(seqno)
    }

    fn tail(
        &self,
        first: JournalSeq,
    ) -> Pin<Box<dyn Stream<Item = anyhow::Result<(JournalSeq, E)>> + Send + '_>> {
        Box::pin(try_stream! {
            let mut i = first;
            let mut highest_seqno = self.highest_seqno.clone();
            loop {
                highest_seqno.borrow_and_update();
                loop {
                    let page = self.read_page(i)?;
                    if page.is_empty() {
                        break;
                    }
                    for (seqno, entry) in page {
                        yield (seqno, entry);
                        i = JournalSeq(seqno.0 + 1);
                    }
                }
                let _ = highest_seqno
                    .changed()
                    .await;
            }
        })
    }

    async fn latest(&self) -> anyhow::Result<JournalSeq> {
        Ok(*self.highest_seqno.borrow())
    }

    async fn oldest_available(&self) -> anyhow::Result<JournalSeq> {
        Ok(self.inner.read().unwrap().offset)
    }

    async fn trim(&self, before: JournalSeq) -> anyhow::Result<()> {
        let mut inner = self.inner.write().unwrap();
        while inner.offset < before && !inner.entries.is_empty() {
            inner.offset = JournalSeq(inner.offset.0 + 1);
            inner.entries.pop_front();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use core::assert_matches;
    use std::task::Poll;

    use futures::StreamExt;
    use futures::TryStreamExt;
    use obsidian_common::JournalSeq;
    use obsidian_common::TabletJournalEntry;
    use obsidian_common::Timestamp;

    use crate::mem::MemJournal;
    use crate::Journal;

    fn wal_entry(i: usize) -> TabletJournalEntry {
        TabletJournalEntry::Write(Timestamp(i as u64), vec![])
    }

    fn write_timestamp(x: (JournalSeq, TabletJournalEntry)) -> (JournalSeq, Timestamp) {
        if let TabletJournalEntry::Write(ts, _) = x.1 {
            (x.0, ts)
        } else {
            panic!();
        }
    }

    fn write_timestamps(
        journal: &MemJournal<TabletJournalEntry>,
        first: JournalSeq,
    ) -> Vec<(JournalSeq, Timestamp)> {
        let mut out = vec![];
        let mut i = first;
        loop {
            let page = journal.read_page(i).unwrap();
            if page.is_empty() {
                break;
            }
            for (seq, entry) in page {
                out.push(write_timestamp((seq, entry)));
                i = JournalSeq(seq.0 + 1);
            }
        }

        out
    }

    #[tokio::test]
    async fn test_mem_wal() -> anyhow::Result<()> {
        let wal = MemJournal::new();

        assert_eq!(wal.append(wal_entry(1)).await?, JournalSeq(1));
        assert_eq!(wal.append(wal_entry(2)).await?, JournalSeq(2));
        assert_eq!(wal.append(wal_entry(3)).await?, JournalSeq(3));

        assert_eq!(wal.oldest_available().await?, JournalSeq(1));

        assert_eq!(
            write_timestamps(&wal, JournalSeq(2)),
            vec![(JournalSeq(2), Timestamp(2)), (JournalSeq(3), Timestamp(3))]
        );

        let mut tail = wal.tail(JournalSeq(2));

        assert_eq!(
            tail.try_next().await?.map(write_timestamp),
            Some((JournalSeq(2), Timestamp(2)))
        );
        assert_eq!(
            tail.try_next().await?.map(write_timestamp),
            Some((JournalSeq(3), Timestamp(3)))
        );

        assert_matches!(futures::poll!(tail.next()), Poll::Pending);

        assert_eq!(wal.append(wal_entry(4)).await?, JournalSeq(4));

        assert_eq!(
            tail.try_next().await?.map(write_timestamp),
            Some((JournalSeq(4), Timestamp(4)))
        );

        wal.trim(JournalSeq(3)).await?;

        assert_eq!(wal.oldest_available().await?, JournalSeq(3));
        assert_matches!(wal.read_page(JournalSeq(2)), Err(_));
        assert_eq!(
            write_timestamps(&wal, JournalSeq(3)),
            vec![(JournalSeq(3), Timestamp(3)), (JournalSeq(4), Timestamp(4))]
        );

        Ok(())
    }
}
