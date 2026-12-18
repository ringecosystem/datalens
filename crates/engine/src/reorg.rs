use std::collections::{BTreeMap, BTreeSet, HashMap};

use datalens_core::{B256, BlockRange, Error, Finality, Heads, LogSelector};
use datalens_evm::BlockRef;
use datalens_provider::{ProviderError, Purpose, TokenWait};
use datalens_store::{FollowProgress, StoreError};
use tracing::{error, warn};

use crate::chain::Chain;
use crate::engine::{QueryEngine, provider_error};

/// Canonical hashes learned during one tick. The head call already gave `latest`.
pub(crate) struct Canon {
    latest: u64,
    known: HashMap<u64, B256>,
}

impl Canon {
    pub(crate) fn new(heads: &Heads) -> Self {
        Self {
            latest: heads.latest,
            known: HashMap::from([(heads.latest, heads.latest_hash)]),
        }
    }
}

pub(crate) enum HeadCheck {
    /// Every unpromoted follow head is canonical, so rows below them may be promoted.
    Verified,
    /// Unsafe rows were rolled back, or the fetched data was stale. The next tick refetches.
    Reorged,
}

/// Stored hashes by height. Two hashes at one height mean the stored rows disagree.
type Points = BTreeMap<u64, BTreeSet<B256>>;

impl QueryEngine {
    /// One `eth_getBlockByNumber` per distinct unpromoted follow head, usually exactly one
    /// because every group fetches to the same `latest`.
    pub(crate) async fn check_heads(
        &self,
        chain: &Chain,
        progress: &[FollowProgress],
        canon: &mut Canon,
    ) -> Result<HeadCheck, Error> {
        let mut points = Points::new();
        for row in progress
            .iter()
            .filter(|row| row.head_block > row.promoted_to)
        {
            add_head(&mut points, row);
        }
        for (number, hashes) in &points {
            let canonical = self.canonical(chain, canon, *number).await?;
            if hashes.iter().any(|hash| Some(*hash) != canonical) {
                self.roll_back(chain, *number, canon).await?;
                return Ok(HeadCheck::Reorged);
            }
        }
        Ok(HeadCheck::Verified)
    }

    /// `None` above `latest`, where no canonical block exists yet.
    pub(crate) async fn canonical(
        &self,
        chain: &Chain,
        canon: &mut Canon,
        number: u64,
    ) -> Result<Option<B256>, Error> {
        if number > canon.latest {
            return Ok(None);
        }
        if let Some(hash) = canon.known.get(&number) {
            return Ok(Some(*hash));
        }
        let block = chain
            .evm
            .block_by_number(
                BlockRef::Number(number),
                Purpose::Reorg,
                None,
                TokenWait::UntilToken,
                Finality::Unsafe,
            )
            .await
            .map_err(provider_error)?
            // At or below latest, a missing block is a lagging provider node. The tick stops
            // and retries without touching follow progress.
            .ok_or_else(|| provider_error(ProviderError::NotReady))?;
        canon.known.insert(number, block.hash);
        Ok(Some(block.hash))
    }

    /// Finds the lowest stored height off the canonical chain, deletes unsafe rows from there,
    /// and rewinds follow progress. The search covers `reorg_window_blocks` below the top and
    /// widens to every unpromoted height when the whole window is off-canonical. A fork that
    /// deep is still rolled back, then follow halts. Returns `false` when every stored hash is
    /// canonical, which means the conflicting fetch was the stale side.
    pub(crate) async fn roll_back(
        &self,
        chain: &Chain,
        detected: u64,
        canon: &mut Canon,
    ) -> Result<bool, Error> {
        let store = &self.inner.store;
        let progress = store.list_follow(chain.id()).await?;
        let top = progress
            .iter()
            .filter_map(|row| u64::try_from(row.head_block).ok())
            .chain([detected])
            .max()
            .unwrap_or(detected);
        let floor = top.saturating_sub(chain.settings.reorg_window_blocks.get());
        let mut points = self.points(chain, &progress, floor, top).await?;
        let mut found = self.first_bad(chain, canon, &points).await?;

        let unpromoted_from = progress
            .iter()
            .filter_map(|row| u64::try_from(row.promoted_to + 1).ok())
            .min()
            .unwrap_or(floor);
        let mut beyond_window = false;
        if matches!(found, Some((_, true))) && unpromoted_from < floor {
            let deeper = self
                .points(chain, &progress, unpromoted_from, floor - 1)
                .await?;
            if !deeper.is_empty() {
                beyond_window = true;
                for (number, hashes) in deeper {
                    points.entry(number).or_default().extend(hashes);
                }
                found = self.first_bad(chain, canon, &points).await?;
            }
        }
        let Some((first_bad, lowest)) = found else {
            return Ok(false);
        };

        let max_promoted_to = progress
            .iter()
            .filter_map(|row| {
                u64::try_from(row.promoted_to)
                    .ok()
                    .filter(|height| *height >= row.from_block)
            })
            .max();
        let mut fork = first_bad.min(canon.latest + 1);
        let mut common = points.range(..fork).next_back().map(|(&height, _)| height);
        if let Some(height) =
            max_promoted_to.filter(|height| *height < fork && common <= Some(*height))
        {
            let mut anchors: BTreeSet<_> = progress
                .iter()
                .filter(|row| row.promoted_to == height as i64)
                .filter_map(|row| row.promoted_hash.map(|hash| (height, hash)))
                .collect();
            if anchors.is_empty() {
                anchors.extend(store.latest_durable_hashes(chain.id(), height).await?);
            }
            for (number, hash) in anchors {
                if self.canonical(chain, canon, number).await? != Some(hash) {
                    fork = fork.min(number);
                } else {
                    common = common.max(Some(number));
                }
            }
        }
        let replay_from = common
            .map_or(unpromoted_from, |height| height + 1)
            .min(fork);
        let parent = match replay_from.checked_sub(1) {
            None => B256::ZERO,
            Some(parent) => self
                .canonical(chain, canon, parent)
                .await?
                .ok_or_else(|| Error::Internal(format!("no canonical block {parent}")))?,
        };
        // Every searched point may be bad when the fork starts under them, for example under
        // promoted rows. A stored parent off the canonical chain shows that.
        let deeper = match replay_from.checked_sub(1) {
            Some(below) if lowest => self
                .stored_hash_at(chain, below)
                .await?
                .is_some_and(|stored| stored != parent),
            _ => false,
        };
        let mut tx = store.pool().begin().await.map_err(StoreError::from)?;
        store
            .delete_unsafe_logs_from(&mut tx, chain.id(), replay_from)
            .await?;
        store
            .delete_unsafe_blocks_from(&mut tx, chain.id(), replay_from)
            .await?;
        store
            .delete_unsafe_senders_from(&mut tx, chain.id(), replay_from)
            .await?;
        store
            .rewind_follow(&mut tx, chain.id(), replay_from, &parent)
            .await?;
        tx.commit().await.map_err(StoreError::from)?;

        let name = chain.name().as_str();
        self.inner.metrics.count_reorg(name);
        warn!(
            chain = name,
            fork, replay_from, detected, "rolled back unsafe rows after a fork"
        );
        let conflict = if deeper { replay_from } else { fork };
        if reaches_promoted(conflict, deeper, max_promoted_to) {
            self.inner.metrics.count_finality_violation(name);
            self.halt(chain, "fork reaches promoted follow data")
                .await?;
        } else if common < max_promoted_to {
            self.halt(
                chain,
                "cannot verify the legacy promoted boundary after a fork",
            )
            .await?;
        } else if deeper || beyond_window {
            self.halt(chain, "fork is deeper than reorg_window_blocks")
                .await?;
        }
        Ok(true)
    }

    /// Binary search for the lowest height whose stored hashes are not all canonical. The
    /// flag says whether it is the lowest searched height.
    async fn first_bad(
        &self,
        chain: &Chain,
        canon: &mut Canon,
        points: &Points,
    ) -> Result<Option<(u64, bool)>, Error> {
        let heights: Vec<u64> = points.keys().copied().collect();
        let (mut low, mut high) = (0, heights.len());
        while low < high {
            let mid = (low + high) / 2;
            let canonical = self.canonical(chain, canon, heights[mid]).await?;
            if points[&heights[mid]]
                .iter()
                .any(|hash| Some(*hash) != canonical)
            {
                high = mid;
            } else {
                low = mid + 1;
            }
        }
        Ok(heights.get(low).map(|height| (*height, low == 0)))
    }

    /// The hash any stored block or log row holds at `number`.
    pub(crate) async fn stored_hash_at(
        &self,
        chain: &Chain,
        number: u64,
    ) -> Result<Option<B256>, Error> {
        let store = &self.inner.store;
        if let Some(hash) = store.hash_at(chain.id(), number).await? {
            return Ok(Some(hash));
        }
        let (rows, _) = store
            .read_logs(
                chain.id(),
                &LogSelector::default(),
                BlockRange::new(number, number)?,
                None,
                1,
            )
            .await?;
        Ok(rows.first().map(|row| row.block_hash))
    }

    /// Unsafe row hashes plus known follow head hashes in `[from, to]`.
    async fn points(
        &self,
        chain: &Chain,
        progress: &[FollowProgress],
        from: u64,
        to: u64,
    ) -> Result<Points, Error> {
        let Ok(range) = BlockRange::new(from, to) else {
            return Ok(Points::new());
        };
        let mut points = Points::new();
        for (number, hash) in self.inner.store.unsafe_hashes(chain.id(), range).await? {
            points.entry(number).or_default().insert(hash);
        }
        for row in progress {
            if u64::try_from(row.head_block).is_ok_and(|head| range.contains(head)) {
                add_head(&mut points, row);
            }
        }
        Ok(points)
    }

    /// Persisted, so every replica and every restart stays stopped until an operator calls
    /// `POST /v1/admin/follow/resume`.
    async fn halt(&self, chain: &Chain, reason: &str) -> Result<(), Error> {
        self.inner.store.halt_follow(chain.id(), reason).await?;
        self.inner
            .metrics
            .set_follow_halted(chain.name().as_str(), true);
        error!(chain = %chain.name(), reason, "follow stopped until resumed");
        Ok(())
    }
}

fn reaches_promoted(fork: u64, deeper: bool, max_promoted_to: Option<u64>) -> bool {
    let first_bad = if deeper { fork.saturating_sub(1) } else { fork };
    max_promoted_to.is_some_and(|height| first_bad <= height)
}

/// A follow head with an unknown hash (fresh progress) proves nothing and is skipped.
fn add_head(points: &mut Points, row: &FollowProgress) {
    if let Ok(head) = u64::try_from(row.head_block)
        && row.head_hash != B256::ZERO
    {
        points.entry(head).or_default().insert(row.head_hash);
    }
}

#[cfg(test)]
mod tests {
    use super::reaches_promoted;

    #[test]
    fn only_a_conflicting_height_at_or_below_promotion_violates_finality() {
        assert!(!reaches_promoted(0, false, None));
        assert!(reaches_promoted(0, false, Some(0)));
        assert!(!reaches_promoted(14_302_111, false, Some(14_302_110)));
        assert!(reaches_promoted(14_302_111, true, Some(14_302_110)));
        assert!(!reaches_promoted(14_302_111, true, Some(14_302_109)));
        assert!(reaches_promoted(14_302_111, false, Some(14_302_112)));
    }
}
