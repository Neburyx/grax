//! Where in a run a key is: the first keys of some of its blocks, every block at first and
//! fewer when memory asks for it, down to none: a run without entries is read from its start.

struct Entry {
    offset: u64,
    /// The records in the blocks before this one.
    before: u64,
    key_end: usize,
}

pub(crate) struct Index {
    /// One block in this many has an entry.
    step: u64,
    keys: Vec<u8>,
    entries: Vec<Entry>,
}

impl Index {
    pub(crate) fn new() -> Self {
        Self {
            step: 1,
            keys: Vec::new(),
            entries: Vec::new(),
        }
    }

    /// Notes the block, if it is one to note and the index then holds at most `limit` bytes,
    /// thinned first if it must be. Nothing is allocated past the limit.
    pub(crate) fn offer(&mut self, block: u64, offset: u64, before: u64, key: &[u8], limit: usize) {
        let (entries, keys) = loop {
            if !block.is_multiple_of(self.step) {
                return;
            }
            // Grown by a quarter, not doubled: the share is counted in what is allocated.
            let mut entries = self.entries.capacity();
            if self.entries.len() == entries {
                entries += entries / 4 + 1;
            }
            let mut keys = self.keys.capacity();
            if keys - self.keys.len() < key.len() {
                keys = self.keys.len() + key.len().max(self.keys.len() / 4);
            }
            if keys + entries * size_of::<Entry>() <= limit {
                break (entries, keys);
            }
            if self.entries.len() < 2 || !self.thin() {
                return;
            }
        };
        self.entries.reserve_exact(entries - self.entries.len());
        self.keys.reserve_exact(keys - self.keys.len());
        self.keys.extend_from_slice(key);
        self.entries.push(Entry {
            offset,
            before,
            key_end: self.keys.len(),
        });
    }

    pub(crate) fn bytes(&self) -> usize {
        self.keys.capacity() + self.entries.capacity() * size_of::<Entry>()
    }

    /// Drops every second entry, or the only one, and gives the memory back; false when empty.
    pub(crate) fn thin(&mut self) -> bool {
        if self.entries.is_empty() {
            return false;
        }
        let (mut from, mut to) = (0, 0);
        for i in 0..self.entries.len() {
            let end = self.entries[i].key_end;
            if i % 2 == 0 {
                self.keys.copy_within(from..end, to);
                to += end - from;
                self.entries.swap(i / 2, i);
                self.entries[i / 2].key_end = to;
            }
            from = end;
        }
        // The only entry goes too: a long key can be more than the whole share.
        let kept = if self.entries.len() == 1 {
            to = 0;
            0
        } else {
            self.entries.len().div_ceil(2)
        };
        self.entries.truncate(kept);
        self.keys.truncate(to);
        self.entries.shrink_to_fit();
        self.keys.shrink_to_fit();
        self.step *= 2;
        true
    }

    fn key(&self, i: usize) -> &[u8] {
        let start = i.checked_sub(1).map_or(0, |i| self.entries[i].key_end);
        &self.keys[start..self.entries[i].key_end]
    }

    /// The offset of a block, and the records before it, from which all records with a key of
    /// at least `from` are ahead.
    pub(crate) fn seek(&self, from: &[u8]) -> (u64, u64) {
        // A block that begins with `from` may follow others that hold it too.
        let (mut low, mut high) = (0, self.entries.len());
        while low < high {
            let middle = low.midpoint(high);
            if self.key(middle) < from {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        low.checked_sub(1)
            .map_or((0, 0), |i| (self.entries[i].offset, self.entries[i].before))
    }

    /// Each key with the number of blocks it stands for.
    pub(crate) fn keys(&self) -> impl Iterator<Item = (&[u8], u64)> {
        (0..self.entries.len()).map(|i| (self.key(i), self.step))
    }
}
