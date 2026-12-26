//! Commit latency: every commit's time goes into a histogram of fixed size, made before the first
//! commit, and the percentiles are read from it.

use std::time::Duration;

use super::record::{Figure, Figures};

/// Each power of two is cut into `1 << PARTS_LOG2` equal parts, so that a bucket is less than one
/// percent as wide as the smallest value in it.
const PARTS_LOG2: u32 = 7;
const PARTS: u64 = 1 << PARTS_LOG2;
/// Values below `2 * PARTS` have a bucket each; every further power of two has `PARTS`.
const BUCKETS: usize = ((64 - PARTS_LOG2 + 1) as usize) << PARTS_LOG2;

#[cfg(test)]
thread_local! {
    static NOTED: std::cell::RefCell<Vec<&'static str>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Notes a clock reading of a timed span, or the end of the work inside one, so that a test can
/// tell their order.
pub fn note(_what: &'static str) {
    #[cfg(test)]
    NOTED.with(|noted| noted.borrow_mut().push(_what));
}

/// What this thread noted since it last asked.
#[cfg(test)]
pub fn noted() -> Vec<&'static str> {
    NOTED.with(|noted| noted.take())
}

/// Runs `work` between two readings of `clock`, both taken here, so that what `work` does lies
/// inside the span. With no clock, no time is read.
pub fn timed<T, E>(
    clock: Option<&mut dyn FnMut() -> Duration>,
    work: impl FnOnce() -> Result<T, E>,
) -> Result<(T, Option<(Duration, Duration)>), E> {
    let Some(clock) = clock else {
        return Ok((work()?, None));
    };
    note("clock");
    let start = clock();
    let done = work()?;
    note("clock");
    Ok((done, Some((start, clock()))))
}

/// What a measuring run states of the commits of each `apply` phase.
pub const COMMIT_FIGURES: [&str; 6] = [
    "commit_samples",
    "commit_p50_nanos",
    "commit_p95_nanos",
    "commit_p99_nanos",
    "commit_max_nanos",
    "commit_total_nanos",
];

fn bucket(value: u64) -> usize {
    if value < 2 * PARTS {
        return value as usize;
    }
    let shift = value.ilog2() - PARTS_LOG2;
    ((u64::from(shift) << PARTS_LOG2) + (value >> shift)) as usize
}

/// The largest value that [`bucket`] puts at `at`.
fn largest(at: usize) -> u64 {
    let at = at as u64;
    if at < 2 * PARTS {
        return at;
    }
    let shift = (at >> PARTS_LOG2) - 1;
    let first = PARTS + (at & (PARTS - 1));
    (first << shift) + ((1 << shift) - 1)
}

/// Commit times in nanoseconds.
pub struct Histogram {
    counts: Box<[u64]>,
    samples: u64,
    max: u64,
    total: u64,
}

impl Histogram {
    pub fn new() -> Self {
        Histogram {
            counts: vec![0; BUCKETS].into_boxed_slice(),
            samples: 0,
            max: 0,
            total: 0,
        }
    }

    pub fn record(&mut self, taken: Duration) -> Result<(), &'static str> {
        let nanos =
            u64::try_from(taken.as_nanos()).map_err(|_| "longer than 64 bits of nanoseconds")?;
        let total = self.total.checked_add(nanos);
        self.total = total.ok_or("longer than 64 bits of nanoseconds")?;
        self.counts[bucket(nanos)] += 1;
        self.samples += 1;
        self.max = self.max.max(nanos);
        Ok(())
    }

    /// The nearest-rank percentile: never below the exact value and less than one percent above it.
    fn percentile(&self, percent: u64) -> Option<u64> {
        let rank = (u128::from(self.samples) * u128::from(percent)).div_ceil(100);
        let mut seen = 0;
        let at = self.counts.iter().position(|&count| {
            seen += u128::from(count);
            seen >= rank && seen > 0
        })?;
        Some(largest(at).min(self.max))
    }

    /// The [`COMMIT_FIGURES`].
    pub fn figures(&self) -> Figures {
        let values = [
            Some(self.samples),
            self.percentile(50),
            self.percentile(95),
            self.percentile(99),
            (self.samples > 0).then_some(self.max),
            Some(self.total),
        ];
        COMMIT_FIGURES
            .into_iter()
            .zip(values)
            .map(|(name, value)| {
                let figure = match value {
                    Some(value) => Figure::Measured { value },
                    None => Figure::Inapplicable {
                        reason: "the phase made no commit".into(),
                    },
                };
                (name.to_owned(), figure)
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::{super::second::mix::mix, *};

    #[test]
    fn a_timed_span_holds_the_work_between_its_two_readings() {
        let now = std::cell::Cell::new(Duration::ZERO);
        let work = Duration::from_nanos(5);
        let done = timed(Some(&mut || now.get()), || {
            now.set(now.get() + work);
            Ok::<_, ()>(())
        });
        assert_eq!(done, Ok(((), Some((Duration::ZERO, work)))));
    }

    fn of(samples: &[u64]) -> Histogram {
        let mut histogram = Histogram::new();
        for &sample in samples {
            histogram.record(Duration::from_nanos(sample)).unwrap();
        }
        histogram
    }

    fn values(histogram: &Histogram) -> Vec<Option<u64>> {
        let figures = histogram.figures();
        COMMIT_FIGURES
            .map(|name| match figures[name] {
                Figure::Measured { value } => Some(value),
                _ => None,
            })
            .to_vec()
    }

    #[test]
    fn every_bucket_holds_its_values_and_is_narrower_than_a_hundredth() {
        assert_eq!(BUCKETS, 7424);
        assert_eq!((bucket(u64::MAX), largest(BUCKETS - 1)), (7423, u64::MAX));
        let mut next = 0;
        for at in 0..BUCKETS {
            // The buckets follow one another with no gap and no overlap.
            let last = largest(at);
            assert_eq!((bucket(next), bucket(last)), (at, at), "{at}");
            assert!((last - next) * 100 <= next, "{at}: {next}..={last}");
            next = last.wrapping_add(1);
        }
    }

    #[test]
    fn percentiles_are_the_nearest_rank_and_the_maximum_is_exact() {
        // Below 256 nanoseconds every value has its own bucket.
        let samples: Vec<u64> = (1..=200).collect();
        assert_eq!(
            values(&of(&samples)),
            [200, 100, 190, 198, 200, 20100].map(Some)
        );
        assert_eq!(values(&of(&[7])), [1, 7, 7, 7, 7, 7].map(Some));
        // 101 samples: the ranks are 51, 96 and 100.
        let samples: Vec<u64> = (1..=101).rev().collect();
        assert_eq!(
            values(&of(&samples)),
            [101, 51, 96, 100, 101, 5151].map(Some)
        );
        // A bucket's top is given, but never above the maximum.
        assert_eq!(values(&of(&[1000]))[1], Some(1000));
        assert_eq!(values(&of(&[1000, 5000]))[1], Some(1003));
        assert_eq!(values(&of(&[])), [Some(0), None, None, None, None, Some(0)]);
    }

    #[test]
    fn large_samples_are_within_a_hundredth_of_the_exact_percentiles() {
        let mut samples: Vec<u64> = (0..10_000).map(|at| mix(at) >> (14 + at % 50)).collect();
        let found = values(&of(&samples));
        samples.sort_unstable();
        for (found, rank) in found[1..4].iter().zip([5000, 9500, 9900]) {
            let (found, exact) = (found.unwrap(), samples[rank - 1]);
            assert!(found >= exact && found - exact <= exact / 100, "{rank}");
        }
        assert_eq!(found[4], samples.last().copied());
        assert_eq!(found[5], Some(samples.iter().sum()));
    }
}
