//! Cold frontier records. The hot window stays in RAM; the rest is a JSONL file.
//!
//! BFS and DFS read the file in insertion order. Best-first compacts it and
//! keeps the highest scores when the hot heap runs dry.

use serde::Serialize;
use serde::de::DeserializeOwned;
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

pub struct Spill {
    path: PathBuf,
    read_pos: u64,
    pending: usize,
    cleanup: bool,
}

impl Spill {
    pub fn open(path: PathBuf, cleanup: bool) -> Self {
        let _ = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&path);
        Self {
            path,
            read_pos: 0,
            pending: 0,
            cleanup,
        }
    }

    pub fn resume(path: PathBuf, read_pos: u64) -> Self {
        let pending = count_from(&path, read_pos);
        Self {
            path,
            read_pos,
            pending,
            cleanup: false,
        }
    }

    pub fn pending(&self) -> usize {
        self.pending
    }

    pub fn read_pos(&self) -> u64 {
        self.read_pos
    }

    pub fn push_all<T: Serialize>(&mut self, items: &[T]) {
        if items.is_empty() {
            return;
        }
        let Ok(mut file) = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)
        else {
            return;
        };
        for item in items {
            let Ok(line) = serde_json::to_string(item) else {
                continue;
            };
            if writeln!(file, "{line}").is_ok() {
                self.pending += 1;
            }
        }
        let _ = file.flush();
    }

    /// Next `cap` records in file order.
    pub fn refill<T: DeserializeOwned>(&mut self, cap: usize) -> Vec<T> {
        if self.pending == 0 || cap == 0 {
            return Vec::new();
        }
        let Ok(mut file) = File::open(&self.path) else {
            return Vec::new();
        };
        if file.seek(SeekFrom::Start(self.read_pos)).is_err() {
            return Vec::new();
        }
        let mut reader = BufReader::new(file);
        let mut out = Vec::new();
        let mut consumed = 0u64;
        while out.len() < cap {
            let mut line = String::new();
            let Ok(n) = reader.read_line(&mut line) else {
                break;
            };
            if n == 0 {
                break;
            }
            consumed += n as u64;
            if let Ok(item) = serde_json::from_str(line.trim_end()) {
                out.push(item);
            }
        }
        self.read_pos += consumed;
        self.pending = self.pending.saturating_sub(out.len());
        out
    }

    /// Keep the highest-scoring `cap` records. The remainder is rewritten in
    /// one pass so the cold set does not have to sit in RAM.
    pub fn take_best<T, S, R>(&mut self, cap: usize, score: S, rebuild: R) -> Vec<T>
    where
        T: DeserializeOwned + Clone,
        S: Fn(&T) -> f64,
        R: Fn(&T) -> String,
    {
        if self.pending == 0 || cap == 0 {
            return Vec::new();
        }
        let Ok(mut file) = File::open(&self.path) else {
            return Vec::new();
        };
        if file.seek(SeekFrom::Start(self.read_pos)).is_err() {
            return Vec::new();
        }
        let tmp_path = temp_path(&self.path);
        let Ok(mut tmp) = File::create(&tmp_path) else {
            return Vec::new();
        };
        let mut best: std::collections::BinaryHeap<Ranked<T>> = std::collections::BinaryHeap::new();
        let mut written = 0usize;
        for line in BufReader::new(file).lines() {
            let Ok(line) = line else {
                continue;
            };
            let Ok(item) = serde_json::from_str::<T>(line.trim_end()) else {
                continue;
            };
            let ranked = Ranked::new(score(&item), item);
            if best.len() < cap {
                best.push(ranked);
                continue;
            }
            if ranked.score > best.peek().map(|low| low.score).unwrap_or(f64::MIN) {
                if let Some(low) = best.pop() {
                    if writeln!(tmp, "{}", rebuild(&low.item)).is_ok() {
                        written += 1;
                    }
                }
                best.push(ranked);
            } else if writeln!(tmp, "{}", rebuild(&ranked.item)).is_ok() {
                written += 1;
            }
        }
        let _ = tmp.flush();
        if fs::rename(&tmp_path, &self.path).is_err() {
            let _ = fs::remove_file(&tmp_path);
            return Vec::new();
        }
        self.read_pos = 0;
        self.pending = written;
        best.into_iter().map(|ranked| ranked.item).collect()
    }
}

/// Min-heap entry: `BinaryHeap` pops the greatest `Ord`, so a lower score
/// compares as greater and leaves the heap first.
struct Ranked<T> {
    score: f64,
    item: T,
}

impl<T> Ranked<T> {
    fn new(score: f64, item: T) -> Self {
        Self { score, item }
    }
}

impl<T> PartialEq for Ranked<T> {
    fn eq(&self, other: &Self) -> bool {
        self.score == other.score
    }
}
impl<T> Eq for Ranked<T> {}
impl<T> PartialOrd for Ranked<T> {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl<T> Ord for Ranked<T> {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        other
            .score
            .partial_cmp(&self.score)
            .unwrap_or(std::cmp::Ordering::Equal)
    }
}

impl Drop for Spill {
    fn drop(&mut self) {
        if self.cleanup {
            let _ = fs::remove_file(&self.path);
        }
    }
}

fn count_from(path: &Path, read_pos: u64) -> usize {
    let Ok(mut file) = File::open(path) else {
        return 0;
    };
    if file.seek(SeekFrom::Start(read_pos)).is_err() {
        return 0;
    }
    BufReader::new(file).lines().count()
}

fn temp_path(path: &Path) -> PathBuf {
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(".tmp");
    PathBuf::from(tmp)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
    struct Row {
        n: u32,
        score: f64,
    }

    #[test]
    fn fifo_refill_preserves_order() {
        let path = std::env::temp_dir().join(format!("crawl4rs-spill-fifo-{}", std::process::id()));
        let _ = fs::remove_file(&path);
        let mut spill = Spill::open(path.clone(), true);
        spill.push_all(&[
            Row { n: 1, score: 0.1 },
            Row { n: 2, score: 0.2 },
            Row { n: 3, score: 0.3 },
        ]);
        let first: Vec<Row> = spill.refill(2);
        assert_eq!(
            first.iter().map(|row| row.n).collect::<Vec<_>>(),
            vec![1, 2]
        );
        let rest: Vec<Row> = spill.refill(8);
        assert_eq!(rest.iter().map(|row| row.n).collect::<Vec<_>>(), vec![3]);
        assert_eq!(spill.pending(), 0);
        let _ = fs::remove_file(&path);
    }
}
