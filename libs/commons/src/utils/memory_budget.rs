//! A process-wide cap on memory held by in-flight reads.
//!
//! Formats that cannot be streamed, such as Parquet, buffer a whole row group
//! per read. Concurrent reads multiply that, so without a shared cap enough of
//! them exhaust the container's memory and the process is OOM killed.
//!
//! Three limits work together. A byte budget covers what a reader can
//! estimate per fetch: the fetched bytes and the memory needed to decode
//! them. The reservation travels with the fetched [`Bytes`] and is returned
//! only when the last clone of them drops. A separate metadata pool covers
//! parsed file footers, which stay in memory for a whole read. A cap on
//! concurrent reads covers what is per stream rather than per fetch, such as
//! decoded batches, encoding and transport buffers.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use metrics::{counter, gauge};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};

use crate::api::errors::ConnectorError;

pub const READ_BUFFER_BUDGET_BYTES: &str = "dch_read_buffer_budget_bytes";
pub const READ_BUFFER_RESERVED_BYTES: &str = "dch_read_buffer_reserved_bytes";
pub const READ_BUFFER_MAX_READS: &str = "dch_read_buffer_max_reads";
pub const READ_BUFFER_ACTIVE_READS: &str = "dch_read_buffer_active_reads";
pub const READ_BUFFER_WAITS_TOTAL: &str = "dch_read_buffer_waits_total";
pub const READ_BUFFER_REJECTIONS_TOTAL: &str = "dch_read_buffer_rejections_total";
pub const READ_BUFFER_METADATA_BUDGET_BYTES: &str = "dch_read_buffer_metadata_budget_bytes";
pub const READ_BUFFER_METADATA_RESERVED_BYTES: &str = "dch_read_buffer_metadata_reserved_bytes";

/// A single file's metadata may take at most this fraction of the metadata
/// pool, so one large footer does not stall every other read.
const METADATA_SHARES: u64 = 4;

/// Permits are counted in KiB so that a single reservation, which tokio caps
/// at `u32::MAX` permits, can cover up to 4 TiB.
const UNIT: u64 = 1024;

fn units(bytes: u64) -> u64 {
    bytes.div_ceil(UNIT)
}

const MIB: u64 = 1024 * 1024;

#[derive(Clone, Copy)]
pub enum Rounding {
    Up,
    Down,
}

/// A need rounds up and a budget down, so a need just over the budget never
/// prints as equal to it.
pub fn describe_size(bytes: u64, rounding: Rounding) -> String {
    let (unit, name) = if bytes >= MIB { (MIB, "MiB") } else { (1024, "KiB") };
    let value = match rounding {
        Rounding::Up => bytes.div_ceil(unit),
        Rounding::Down => bytes / unit,
    };
    format!("{value} {name}")
}

fn describe_wait(wait: Duration) -> String {
    if wait < Duration::from_secs(1) {
        format!("{}ms", wait.as_millis())
    } else {
        format!("{}s", wait.as_secs())
    }
}

#[derive(Debug)]
pub struct MemoryBudget {
    permits: Arc<Semaphore>,
    total_units: u64,
    metadata: Arc<Semaphore>,
    metadata_units: u64,
    reads: Option<Arc<Semaphore>>,
    max_reads: Option<usize>,
}

fn pool_units(bytes: u64) -> u64 {
    units(bytes).clamp(1, u64::from(u32::MAX))
}

impl MemoryBudget {
    /// A budget of `bytes`, with a metadata pool of a quarter of that until
    /// [`with_metadata_budget`](Self::with_metadata_budget) sets one.
    pub fn new(bytes: u64) -> Self {
        let total_units = pool_units(bytes);
        gauge!(READ_BUFFER_BUDGET_BYTES).set((total_units * UNIT) as f64);
        Self {
            permits: Arc::new(Semaphore::new(total_units as usize)),
            total_units,
            metadata: Arc::new(Semaphore::new(0)),
            metadata_units: 0,
            reads: None,
            max_reads: None,
        }
        .with_metadata_budget(bytes / 4)
    }

    /// Sets the pool that parsed footers are held to.
    pub fn with_metadata_budget(mut self, bytes: u64) -> Self {
        self.metadata_units = pool_units(bytes);
        self.metadata = Arc::new(Semaphore::new(self.metadata_units as usize));
        gauge!(READ_BUFFER_METADATA_BUDGET_BYTES).set((self.metadata_units * UNIT) as f64);
        self
    }

    /// Limits how many reads may be in progress at once, whatever their size.
    pub fn with_max_reads(mut self, max_reads: usize) -> Self {
        let max_reads = max_reads.max(1);
        gauge!(READ_BUFFER_MAX_READS).set(max_reads as f64);
        self.reads = Some(Arc::new(Semaphore::new(max_reads)));
        self.max_reads = Some(max_reads);
        self
    }

    pub fn bytes(&self) -> u64 {
        self.total_units * UNIT
    }

    pub fn max_reads(&self) -> Option<usize> {
        self.max_reads
    }

    pub fn available_bytes(&self) -> u64 {
        self.permits.available_permits() as u64 * UNIT
    }

    pub fn metadata_bytes(&self) -> u64 {
        self.metadata_units * UNIT
    }

    /// The most metadata one file may hold.
    pub fn metadata_cap(&self) -> u64 {
        self.metadata_bytes() / METADATA_SHARES
    }

    pub fn available_metadata_bytes(&self) -> u64 {
        self.metadata.available_permits() as u64 * UNIT
    }

    /// Waits up to `wait` for `bytes` of the metadata pool. Callers check
    /// [`metadata_cap`](Self::metadata_cap) first.
    pub async fn reserve_metadata(&self, bytes: u64, wait: Duration) -> Result<MetadataReservation, ConnectorError> {
        let needed = units(bytes).min(self.metadata_units);
        let permit = if needed == 0 {
            None
        } else {
            Some(
                acquire(&self.metadata, needed as u32, "metadata", wait)
                    .await
                    .map_err(|_| self.metadata_timeout(bytes, wait))?,
            )
        };
        gauge!(READ_BUFFER_METADATA_RESERVED_BYTES).increment((needed * UNIT) as f64);
        Ok(MetadataReservation {
            pool: self.metadata.clone(),
            permit,
            units: needed,
        })
    }

    fn metadata_timeout(&self, bytes: u64, wait: Duration) -> ConnectorError {
        ConnectorError::ResourceExhausted(format!(
            "timed out after {} waiting for {} of the {} Parquet metadata budget; too many concurrent reads",
            describe_wait(wait),
            describe_size(bytes, Rounding::Up),
            describe_size(self.metadata_bytes(), Rounding::Down)
        ))
    }

    /// Refuses a read that can never fit, with `message` explaining why.
    pub fn refuse(&self, message: String) -> ConnectorError {
        counter!(READ_BUFFER_REJECTIONS_TOTAL, "reason" => "oversized").increment(1);
        ConnectorError::ResourceExhausted(message)
    }

    /// The message for `what` needing `bytes` of read buffer, more than the
    /// whole budget.
    pub fn exceeds_budget(&self, what: &str, bytes: u64, advice: &str) -> String {
        format!(
            "{what} needs {} of read buffer, more than the {} read buffer budget; {advice}",
            describe_size(bytes, Rounding::Up),
            describe_size(self.bytes(), Rounding::Down)
        )
    }

    /// Whether `bytes` could ever be reserved at once.
    pub fn fits(&self, bytes: u64) -> bool {
        units(bytes) <= self.total_units
    }

    /// Fails for a request that no amount of waiting could satisfy, so a
    /// reader can refuse it before streaming anything.
    pub fn check_fits(&self, bytes: u64) -> Result<(), ConnectorError> {
        if self.fits(bytes) {
            return Ok(());
        }
        Err(self.refuse(self.exceeds_budget(
            "a row group",
            bytes,
            "raise the Flight memory limit or write the file with smaller row groups",
        )))
    }

    /// Waits up to `wait` for `bytes` to become free.
    pub async fn reserve(&self, bytes: u64, wait: Duration) -> Result<Reservation, ConnectorError> {
        self.check_fits(bytes)?;
        let needed = units(bytes);
        if needed == 0 {
            return Ok(Reservation { lease: None });
        }
        let permit = acquire(&self.permits, needed as u32, "bytes", wait)
            .await
            .map_err(|_| {
                ConnectorError::ResourceExhausted(format!(
                    "timed out after {} waiting for {} of the {} read buffer budget; too many concurrent reads",
                    describe_wait(wait),
                    describe_size(bytes, Rounding::Up),
                    describe_size(self.bytes(), Rounding::Down)
                ))
            })?;
        let bytes = needed * UNIT;
        gauge!(READ_BUFFER_RESERVED_BYTES).increment(bytes as f64);
        Ok(Reservation {
            lease: Some(Arc::new(Lease { _permit: permit, bytes })),
        })
    }

    /// Admits one read, waiting up to `wait` for another to finish. The read
    /// counts as in progress until the returned slot drops.
    pub async fn begin_read(&self, wait: Duration) -> Result<ReadSlot, ConnectorError> {
        let permit = match &self.reads {
            None => None,
            Some(reads) => Some(acquire(reads, 1, "reads", wait).await.map_err(|_| {
                ConnectorError::ResourceExhausted(format!(
                    "timed out after {} waiting for one of {} concurrent read slots; too many concurrent reads",
                    describe_wait(wait),
                    self.max_reads.unwrap_or_default()
                ))
            })?),
        };
        gauge!(READ_BUFFER_ACTIVE_READS).increment(1.0);
        Ok(ReadSlot { _permit: permit })
    }
}

struct TimedOut;

async fn acquire(
    semaphore: &Arc<Semaphore>,
    permits: u32,
    resource: &'static str,
    wait: Duration,
) -> Result<OwnedSemaphorePermit, TimedOut> {
    match semaphore.clone().try_acquire_many_owned(permits) {
        Ok(permit) => return Ok(permit),
        Err(TryAcquireError::NoPermits) => {
            counter!(READ_BUFFER_WAITS_TOTAL, "resource" => resource).increment(1);
        },
        Err(TryAcquireError::Closed) => return Err(TimedOut),
    }
    match tokio::time::timeout(wait, semaphore.clone().acquire_many_owned(permits)).await {
        Ok(Ok(permit)) => Ok(permit),
        Ok(Err(_closed)) => Err(TimedOut),
        Err(_elapsed) => {
            counter!(READ_BUFFER_REJECTIONS_TOTAL, "reason" => "timeout").increment(1);
            Err(TimedOut)
        },
    }
}

struct Lease {
    _permit: OwnedSemaphorePermit,
    bytes: u64,
}

impl Drop for Lease {
    fn drop(&mut self) {
        gauge!(READ_BUFFER_RESERVED_BYTES).decrement(self.bytes as f64);
    }
}

/// Budget reserved for one fetch. It is returned once this reservation and
/// every [`Bytes`] passed through [`hold`](Reservation::hold) have dropped.
pub struct Reservation {
    lease: Option<Arc<Lease>>,
}

struct Held {
    data: Bytes,
    _lease: Arc<Lease>,
}

impl AsRef<[u8]> for Held {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

impl Reservation {
    /// Ties the reservation to `data`, so it is kept until every clone and
    /// slice of the returned bytes has dropped.
    pub fn hold(&self, data: Bytes) -> Bytes {
        match &self.lease {
            Some(lease) => Bytes::from_owner(Held {
                data,
                _lease: lease.clone(),
            }),
            None => data,
        }
    }
}

/// Part of the metadata pool, held for as long as a parsed footer is.
pub struct MetadataReservation {
    pool: Arc<Semaphore>,
    permit: Option<OwnedSemaphorePermit>,
    units: u64,
}

impl MetadataReservation {
    pub fn bytes(&self) -> u64 {
        self.units * UNIT
    }

    /// Changes the reservation to `bytes` without waiting, and tells
    /// whether it now holds that much. Shrinking always succeeds; growing
    /// succeeds only when the difference is free. A caller that cannot grow
    /// drops what it parsed before waiting for the larger amount, since the
    /// pool cannot see memory held while waiting.
    pub fn try_resize(&mut self, budget: &MemoryBudget, bytes: u64) -> bool {
        let needed = units(bytes).min(budget.metadata_units);
        if needed < self.units {
            let excess = (self.units - needed) as usize;
            drop(self.permit.as_mut().and_then(|permit| permit.split(excess)));
            self.set_units(needed);
            return true;
        }
        if needed == self.units {
            return true;
        }
        let Ok(more) = self.pool.clone().try_acquire_many_owned((needed - self.units) as u32) else {
            return false;
        };
        match &mut self.permit {
            Some(permit) => permit.merge(more),
            None => self.permit = Some(more),
        }
        self.set_units(needed);
        true
    }

    fn set_units(&mut self, units: u64) {
        let change = units as f64 - self.units as f64;
        gauge!(READ_BUFFER_METADATA_RESERVED_BYTES).increment(change * UNIT as f64);
        self.units = units;
    }
}

impl Drop for MetadataReservation {
    fn drop(&mut self) {
        gauge!(READ_BUFFER_METADATA_RESERVED_BYTES).decrement((self.units * UNIT) as f64);
    }
}

pub struct ReadSlot {
    _permit: Option<OwnedSemaphorePermit>,
}

impl Drop for ReadSlot {
    fn drop(&mut self) {
        gauge!(READ_BUFFER_ACTIVE_READS).decrement(1.0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const WAIT: Duration = Duration::from_secs(5);

    #[tokio::test]
    async fn reserves_and_releases_on_drop() {
        let budget = MemoryBudget::new(10 * UNIT);
        let reservation = budget.reserve(4 * UNIT, WAIT).await.unwrap();
        assert_eq!(budget.available_bytes(), 6 * UNIT);
        drop(reservation);
        assert_eq!(budget.available_bytes(), 10 * UNIT);
    }

    #[tokio::test]
    async fn rounds_partial_units_up() {
        let budget = MemoryBudget::new(10 * UNIT);
        let _reservation = budget.reserve(1, WAIT).await.unwrap();
        assert_eq!(budget.available_bytes(), 9 * UNIT);
    }

    #[tokio::test]
    async fn zero_bytes_needs_no_budget() {
        let budget = MemoryBudget::new(UNIT);
        let _held = budget.reserve(UNIT, WAIT).await.unwrap();
        budget.reserve(0, Duration::from_millis(10)).await.unwrap();
    }

    #[tokio::test]
    async fn request_over_the_whole_budget_fails_without_waiting() {
        let budget = MemoryBudget::new(64 * MIB);
        let started = std::time::Instant::now();
        let err = budget.reserve(110 * MIB, Duration::from_secs(60)).await.err().unwrap();
        assert!(started.elapsed() < Duration::from_secs(1));
        assert!(matches!(err, ConnectorError::ResourceExhausted(_)), "{err:?}");
        assert!(
            err.message()
                .starts_with("a row group needs 110 MiB of read buffer, more than the 64 MiB read buffer budget"),
            "{}",
            err.message()
        );
    }

    #[test]
    fn check_fits_accepts_exactly_the_budget() {
        let budget = MemoryBudget::new(64 * MIB);
        budget.check_fits(64 * MIB).unwrap();
        assert!(budget.check_fits(64 * MIB + 1).is_err());
    }

    #[tokio::test]
    async fn waits_for_another_read_to_release() {
        let budget = Arc::new(MemoryBudget::new(10 * UNIT));
        let first = budget.reserve(8 * UNIT, WAIT).await.unwrap();

        let waiter = {
            let budget = budget.clone();
            tokio::spawn(async move { budget.reserve(8 * UNIT, WAIT).await.map(|_| ()) })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!waiter.is_finished(), "the second reservation should wait");

        drop(first);
        waiter.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn times_out_when_the_budget_stays_full() {
        let budget = MemoryBudget::new(10 * UNIT);
        let _first = budget.reserve(10 * UNIT, WAIT).await.unwrap();
        let err = budget.reserve(UNIT, Duration::from_millis(50)).await.err().unwrap();
        assert!(matches!(err, ConnectorError::ResourceExhausted(_)), "{err:?}");
        assert!(err.message().starts_with("timed out after 50ms"), "{}", err.message());
        assert!(err.message().contains("too many concurrent reads"), "{}", err.message());
    }

    #[tokio::test]
    async fn a_cancelled_waiter_takes_nothing() {
        let budget = MemoryBudget::new(10 * UNIT);
        let first = budget.reserve(10 * UNIT, WAIT).await.unwrap();
        let waiter = budget.reserve(4 * UNIT, WAIT);
        assert!(
            tokio::time::timeout(Duration::from_millis(20), waiter).await.is_err(),
            "the waiter is cancelled while queued"
        );
        drop(first);
        assert_eq!(budget.available_bytes(), 10 * UNIT);
    }

    #[tokio::test]
    async fn held_bytes_keep_the_reservation_until_the_last_one_drops() {
        let budget = MemoryBudget::new(10 * UNIT);
        let reservation = budget.reserve(1024 + 1, WAIT).await.unwrap();
        let a = reservation.hold(Bytes::from(vec![1u8; 1]));
        let b = reservation.hold(Bytes::from(vec![2u8; 1024]));
        drop(reservation);
        assert_eq!(budget.available_bytes(), 8 * UNIT, "held bytes outlive the reservation");

        let slice = a.slice(0..1);
        drop(a);
        drop(b);
        assert_eq!(
            budget.available_bytes(),
            8 * UNIT,
            "a slice still holds the reservation"
        );
        assert_eq!(&slice[..], &[1u8]);
        drop(slice);
        assert_eq!(budget.available_bytes(), 10 * UNIT);
    }

    #[tokio::test]
    async fn read_slots_limit_concurrent_reads() {
        let budget = Arc::new(MemoryBudget::new(10 * UNIT).with_max_reads(2));
        let first = budget.begin_read(WAIT).await.unwrap();
        let _second = budget.begin_read(WAIT).await.unwrap();

        let err = budget.begin_read(Duration::from_millis(50)).await.err().unwrap();
        assert!(matches!(err, ConnectorError::ResourceExhausted(_)), "{err:?}");
        assert!(
            err.message().contains("one of 2 concurrent read slots"),
            "{}",
            err.message()
        );

        let waiter = {
            let budget = budget.clone();
            tokio::spawn(async move { budget.begin_read(WAIT).await.map(|_| ()) })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!waiter.is_finished(), "a third read waits for a slot");
        drop(first);
        waiter.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn metadata_is_held_to_its_own_pool() {
        let budget = MemoryBudget::new(10 * UNIT).with_metadata_budget(8 * UNIT);
        assert_eq!(budget.metadata_cap(), 2 * UNIT);
        let held = budget.reserve_metadata(6 * UNIT, WAIT).await.unwrap();
        assert_eq!(budget.available_metadata_bytes(), 2 * UNIT);
        assert_eq!(budget.available_bytes(), 10 * UNIT, "the byte budget is untouched");

        let err = budget
            .reserve_metadata(4 * UNIT, Duration::from_millis(50))
            .await
            .err()
            .unwrap();
        assert!(err.message().contains("Parquet metadata budget"), "{}", err.message());
        drop(held);
        assert_eq!(budget.available_metadata_bytes(), 8 * UNIT);
    }

    #[tokio::test]
    async fn a_metadata_reservation_shrinks_and_grows_only_into_free_space() {
        let budget = MemoryBudget::new(10 * UNIT).with_metadata_budget(8 * UNIT);
        let mut held = budget.reserve_metadata(6 * UNIT, WAIT).await.unwrap();

        assert!(held.try_resize(&budget, 2 * UNIT));
        assert_eq!(held.bytes(), 2 * UNIT);
        assert_eq!(budget.available_metadata_bytes(), 6 * UNIT);

        assert!(held.try_resize(&budget, 5 * UNIT));
        assert_eq!(budget.available_metadata_bytes(), 3 * UNIT);

        let other = budget.reserve_metadata(3 * UNIT, WAIT).await.unwrap();
        assert!(!held.try_resize(&budget, 7 * UNIT), "growing past the free pool fails");
        assert_eq!(held.bytes(), 5 * UNIT, "a failed grow keeps what was held");
        drop(other);
        assert!(held.try_resize(&budget, 7 * UNIT));
        assert_eq!(held.bytes(), 7 * UNIT);
        drop(held);
        assert_eq!(budget.available_metadata_bytes(), 8 * UNIT);
    }

    #[tokio::test]
    async fn reads_are_unlimited_without_a_cap() {
        let budget = MemoryBudget::new(UNIT);
        let slots: Vec<_> = futures::future::join_all((0..64).map(|_| budget.begin_read(WAIT))).await;
        assert!(slots.iter().all(Result::is_ok));
    }
}
