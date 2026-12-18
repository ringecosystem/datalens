#[path = "common/mod.rs"]
mod common;

use datalens_core::wire::{
    Anchor, FollowInfo, IncompleteReason, LogRecord, Segment, SegmentSource, WatchRequest,
};
use datalens_core::{ChainName, Dataset, Finality, LogRow, LogSelector, QueryFinality};
use datalens_engine::QueryEngine;
use prometheus::Registry;
use serde_json::Value;
use sqlx::PgPool;

use common::follow_chain::{
    FollowChain, any_transfer, follow_chain, follow_engine, follow_settings, metrics_text, request,
    usdc,
};
use common::{caller, chain_id, range};

const START: u64 = 10_000;

fn records(rows: Vec<LogRow>, finality: Finality) -> Vec<Value> {
    rows.into_iter()
        .map(|row| {
            let mut record = LogRecord::from(row);
            record.finality = finality;
            serde_json::to_value(record).unwrap()
        })
        .collect()
}

fn ethereum() -> ChainName {
    ChainName::new("ethereum").unwrap()
}

async fn setup(pool: &PgPool) -> (FollowChain, QueryEngine, Registry) {
    let mock = FollowChain::spawn(START).await;
    let registry = Registry::new();
    let engine = follow_engine(
        pool,
        vec![follow_chain("ethereum", 1, mock.rpc.url())],
        follow_settings(),
        &registry,
    )
    .await;
    (mock, engine, registry)
}

#[sqlx::test(migrations = false)]
async fn a_reorg_deletes_unsafe_rows_from_the_fork_and_follow_refetches_them(pool: PgPool) {
    let (mock, engine, registry) = setup(&pool).await;
    let ask = request(
        "ethereum",
        usdc(),
        range(9_993, START),
        QueryFinality::LatestOnly,
    );
    engine.query(&caller(), ask.clone()).await.unwrap();
    engine.tick_once(&ethereum()).await.unwrap();
    let old_anchor = mock.hash(START);

    mock.reorg_from(9_997, 7);
    engine.tick_once(&ethereum()).await.unwrap();
    assert_eq!(mock.count("eth_getLogs"), 1);
    let response = engine.query(&caller(), ask.clone()).await.unwrap();
    assert_eq!(response.served, Some(range(9_993, 9_996)));
    assert_eq!(response.next_start, Some(9_997));
    assert_eq!(response.incomplete_reason, Some(IncompleteReason::Pending));
    assert_eq!(
        response.segments,
        vec![Segment {
            start: 9_993,
            end: 9_996,
            source: SegmentSource::Hot,
            finality: Finality::Unsafe,
            anchor: Some(Anchor {
                number: 9_996,
                hash: mock.hash(9_996),
            }),
        }]
    );
    assert_eq!(
        engine
            .store()
            .unsafe_hashes(chain_id(), range(9_993, START))
            .await
            .unwrap()
            .into_iter()
            .map(|(number, _)| number)
            .collect::<Vec<_>>(),
        vec![9_993, 9_994, 9_995, 9_996]
    );
    let text = metrics_text(&registry);
    assert!(
        text.contains("datalens_reorgs_total{chain=\"ethereum\"} 1"),
        "{text}"
    );
    assert!(!text.contains("datalens_finality_violations_total{chain=\"ethereum\"} 1"));

    engine.tick_once(&ethereum()).await.unwrap();
    assert_eq!(mock.count("eth_getLogs"), 2);
    let response = engine.query(&caller(), ask).await.unwrap();
    assert_eq!(response.served, Some(range(9_993, START)));
    let anchor = response.segments[0].anchor.unwrap();
    assert_eq!(anchor.number, START);
    assert_eq!(anchor.hash, mock.hash(START));
    assert_ne!(anchor.hash, old_anchor);
    assert_eq!(
        response.rows,
        records(mock.logs(&usdc(), range(9_993, START)), Finality::Unsafe)
    );
}

#[sqlx::test(migrations = false)]
async fn an_unpromoted_tip_can_be_replaced_and_finalized_between_ticks(pool: PgPool) {
    let (mock, engine, registry) = setup(&pool).await;
    engine
        .watch(&caller(), watch("ethereum", Dataset::EvmLogs, Some(usdc())))
        .await
        .unwrap();
    engine.tick_once(&ethereum()).await.unwrap();
    mock.advance(common::follow_chain::SAFE_LAG);
    engine.tick_once(&ethereum()).await.unwrap();
    let store = engine.store();
    assert_eq!(
        store.list_follow(chain_id()).await.unwrap()[0].promoted_to,
        START as i64
    );

    mock.reorg_from(START + 1, 7);
    mock.advance(common::follow_chain::FINALIZED_LAG);
    let heads = engine.tick_once(&ethereum()).await.unwrap();
    assert!(heads.finalized > START);
    assert_eq!(store.follow_halt(chain_id()).await.unwrap(), None);
    let progress = store.list_follow(chain_id()).await.unwrap();
    assert_eq!(progress[0].head_block, START as i64);
    assert_eq!(progress[0].promoted_to, START as i64);
    assert!(
        !metrics_text(&registry)
            .contains("datalens_finality_violations_total{chain=\"ethereum\"} 1")
    );
}

#[sqlx::test(migrations = false)]
async fn a_new_selector_during_a_retry_does_not_count_as_promotion(pool: PgPool) {
    let (mock, engine, registry) = setup(&pool).await;
    engine
        .watch(&caller(), watch("ethereum", Dataset::EvmLogs, Some(usdc())))
        .await
        .unwrap();
    engine.tick_once(&ethereum()).await.unwrap();
    let old_tip = mock.hash(START);
    mock.reorg_from(START, 7);
    mock.advance(common::follow_chain::FINALIZED_LAG);
    mock.hide_block(Some(START));
    let heads = engine.tick_once(&ethereum()).await.unwrap();
    assert_eq!(heads.finalized, START);
    mock.hide_block(None);
    engine
        .watch(&caller(), watch("ethereum", Dataset::EvmBlocks, None))
        .await
        .unwrap();
    engine.tick_once(&ethereum()).await.unwrap();

    let store = engine.store();
    assert_eq!(store.follow_halt(chain_id()).await.unwrap(), None);
    let progress = store.list_follow(chain_id()).await.unwrap();
    let logs = progress
        .iter()
        .find(|row| row.dataset == Dataset::EvmLogs)
        .unwrap();
    assert_eq!(logs.head_block, START as i64 - 1);
    assert!(progress.iter().any(|row| row.promoted_to > START as i64));
    let text = metrics_text(&registry);
    assert!(text.contains("datalens_reorgs_total{chain=\"ethereum\"} 1"));
    assert!(!text.contains("datalens_finality_violations_total{chain=\"ethereum\"} 1"));

    engine.tick_once(&ethereum()).await.unwrap();
    engine.tick_once(&ethereum()).await.unwrap();
    let tip = range(START, START);
    let ask = request("ethereum", usdc(), tip, QueryFinality::DurableOnly);
    let response = engine.query(&caller(), ask).await.unwrap();
    assert_ne!(mock.hash(START), old_tip);
    assert_eq!(response.served, Some(tip));
    assert_eq!(
        response.rows,
        records(mock.logs(&usdc(), tip), Finality::Finalized)
    );
}

#[sqlx::test(migrations = false)]
async fn a_fork_through_promoted_data_halts_follow_and_keeps_durable_rows(pool: PgPool) {
    let (mock, engine, registry) = setup(&pool).await;
    let ask = request(
        "ethereum",
        usdc(),
        range(9_993, START),
        QueryFinality::LatestOnly,
    );
    engine.query(&caller(), ask).await.unwrap();
    engine.tick_once(&ethereum()).await.unwrap();
    mock.advance(8);
    engine.tick_once(&ethereum()).await.unwrap();
    let promoted = records(mock.logs(&usdc(), range(9_993, START)), Finality::Safe);

    mock.reorg_from(9_998, 9);
    engine.tick_once(&ethereum()).await.unwrap();
    let text = metrics_text(&registry);
    assert!(
        text.contains("datalens_reorgs_total{chain=\"ethereum\"} 1"),
        "{text}"
    );
    assert!(text.contains("datalens_finality_violations_total{chain=\"ethereum\"} 1"));
    assert!(text.contains("datalens_follow_halted{chain=\"ethereum\"} 1"));
    assert!(
        engine
            .store()
            .unsafe_hashes(chain_id(), range(9_993, 10_008))
            .await
            .unwrap()
            .is_empty()
    );

    let durable = request(
        "ethereum",
        usdc(),
        range(9_993, START),
        QueryFinality::DurableOnly,
    );
    let response = engine.query(&caller(), durable).await.unwrap();
    assert_eq!(response.served, Some(range(9_993, START)));
    assert_eq!(response.rows, promoted);

    let get_logs = mock.count("eth_getLogs");
    mock.advance(2);
    engine.tick_once(&ethereum()).await.unwrap();
    assert_eq!(mock.count("eth_getLogs"), get_logs);

    let store = engine.store();
    let progress = store.list_follow(chain_id()).await.unwrap();
    assert_eq!(progress[0].promoted_to, 10_000);
    assert_eq!(
        store.follow_halt(chain_id()).await.unwrap().as_deref(),
        Some("fork reaches promoted follow data")
    );

    // A restarted replica reads the halt from the store and stays stopped.
    let restarted_registry = Registry::new();
    let restarted = follow_engine(
        &pool,
        vec![follow_chain("ethereum", 1, mock.rpc.url())],
        follow_settings(),
        &restarted_registry,
    )
    .await;
    mock.advance(2);
    restarted.tick_once(&ethereum()).await.unwrap();
    assert_eq!(mock.count("eth_getLogs"), get_logs);
    assert!(
        metrics_text(&restarted_registry).contains("datalens_follow_halted{chain=\"ethereum\"} 1")
    );

    let resumed = restarted.resume_follow(&ethereum()).await.unwrap();
    assert_eq!(
        resumed.halt_reason.as_deref(),
        Some("fork reaches promoted follow data")
    );
    assert!(
        metrics_text(&restarted_registry).contains("datalens_follow_halted{chain=\"ethereum\"} 0")
    );
    restarted.tick_once(&ethereum()).await.unwrap();
    assert!(mock.count("eth_getLogs") > get_logs);
    assert_eq!(
        restarted
            .resume_follow(&ethereum())
            .await
            .unwrap()
            .halt_reason,
        None
    );
}

async fn sparse_chain(pool: &PgPool, empty: u64) -> (FollowChain, QueryEngine, Registry) {
    let mock = FollowChain::spawn(100).await;
    mock.omit_logs_at(empty);
    let mut chain = follow_chain("ethereum", 1, mock.rpc.url());
    chain.settings.head_mode = datalens_evm::HeadMode::Lag {
        safe_lag_blocks: 2,
        finalized_lag_blocks: 4,
    };
    let registry = Registry::new();
    let engine = follow_engine(pool, vec![chain], follow_settings(), &registry).await;
    engine
        .watch(&caller(), watch("ethereum", Dataset::EvmLogs, Some(usdc())))
        .await
        .unwrap();
    engine.tick_once(&ethereum()).await.unwrap();
    mock.advance(1);
    engine.tick_once(&ethereum()).await.unwrap();
    mock.advance(1);
    engine.tick_once(&ethereum()).await.unwrap();
    let store = engine.store();
    let progress = store.list_follow(chain_id()).await.unwrap();
    assert_eq!(progress[0].promoted_to, 100);
    assert_eq!(progress[0].promoted_hash, Some(mock.hash(100)));
    assert_eq!(progress[0].head_block, 102);
    (mock, engine, registry)
}

#[sqlx::test(migrations = false)]
async fn a_legacy_empty_promotion_without_a_verifiable_hash_halts_follow(pool: PgPool) {
    let (mock, engine, registry) = sparse_chain(&pool, 100).await;
    sqlx::query("update follow_progress set promoted_hash = null")
        .execute(&pool)
        .await
        .unwrap();
    let store = engine.store();
    let progress = store.list_follow(chain_id()).await.unwrap();
    assert_eq!(progress[0].head_block, 102);
    assert_eq!(progress[0].promoted_to, 100);
    assert_eq!(progress[0].promoted_hash, None);
    mock.reorg_from(100, 9);
    mock.advance(2);
    engine.tick_once(&ethereum()).await.unwrap();
    assert_eq!(
        store.follow_halt(chain_id()).await.unwrap().as_deref(),
        Some("cannot verify the legacy promoted boundary after a fork")
    );
    assert!(
        !metrics_text(&registry)
            .contains("datalens_finality_violations_total{chain=\"ethereum\"} 1")
    );
    assert!(
        store
            .unsafe_hashes(chain_id(), range(101, 102))
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store.list_follow(chain_id()).await.unwrap()[0].promoted_to,
        100
    );
}

#[sqlx::test(migrations = false)]
async fn pre_migration_progress_still_checks_the_last_durable_log(pool: PgPool) {
    let (mock, engine, _) = sparse_chain(&pool, 101).await;
    sqlx::query("update follow_progress set promoted_hash = null")
        .execute(&pool)
        .await
        .unwrap();
    mock.reorg_from(100, 9);
    mock.advance(2);
    engine.tick_once(&ethereum()).await.unwrap();
    assert_eq!(
        engine
            .store()
            .follow_halt(chain_id())
            .await
            .unwrap()
            .as_deref(),
        Some("fork reaches promoted follow data")
    );
}

#[sqlx::test(migrations = false)]
async fn a_new_log_in_a_promoted_empty_block_halts_follow(pool: PgPool) {
    let (mock, engine, registry) = sparse_chain(&pool, 100).await;
    let original = mock.hash(100);
    mock.reorg_from(100, 9);
    mock.advance(2);
    engine.tick_once(&ethereum()).await.unwrap();
    engine.tick_once(&ethereum()).await.unwrap();
    let store = engine.store();
    assert_eq!(
        store.follow_halt(chain_id()).await.unwrap().as_deref(),
        Some("fork reaches promoted follow data")
    );
    assert!(
        metrics_text(&registry)
            .contains("datalens_finality_violations_total{chain=\"ethereum\"} 1")
    );
    let progress = store.list_follow(chain_id()).await.unwrap();
    assert_eq!(progress[0].promoted_hash, Some(original));
    let block = range(100, 100);
    assert_eq!(mock.logs(&usdc(), block).len(), 1);
    let ask = request("ethereum", usdc(), block, QueryFinality::DurableOnly);
    let response = engine.query(&caller(), ask).await.unwrap();
    assert_eq!(response.served, Some(block));
    assert!(response.rows.is_empty());
}

#[sqlx::test(migrations = false)]
async fn a_new_log_in_an_unsafe_gap_is_replayed_and_promoted(pool: PgPool) {
    let (mock, engine, _) = sparse_chain(&pool, 101).await;
    mock.reorg_from(101, 9);
    mock.advance(2);
    engine.tick_once(&ethereum()).await.unwrap();
    let store = engine.store();
    assert_eq!(store.follow_halt(chain_id()).await.unwrap(), None);
    assert_eq!(
        store.list_follow(chain_id()).await.unwrap()[0].head_block,
        100
    );
    engine.tick_once(&ethereum()).await.unwrap();
    engine.tick_once(&ethereum()).await.unwrap();
    let blocks = range(101, 102);
    let ask = request("ethereum", usdc(), blocks, QueryFinality::DurableOnly);
    let response = engine.query(&caller(), ask).await.unwrap();
    assert_eq!(response.served, Some(blocks));
    assert_eq!(response.rows.len(), 2);
    assert_eq!(
        response.rows,
        records(mock.logs(&usdc(), blocks), Finality::Safe)
    );
}

async fn sparse_fork(pool: &PgPool, fork: u64) -> (QueryEngine, Registry) {
    let (mock, engine, registry) = sparse_chain(pool, 101).await;
    let store = engine.store();
    assert_eq!(
        store
            .unsafe_hashes(chain_id(), range(101, 102))
            .await
            .unwrap(),
        vec![(102, mock.hash(102))]
    );

    let promoted_hash = mock.hash(100);
    mock.reorg_from(fork, 9);
    mock.advance(2);
    let heads = engine.tick_once(&ethereum()).await.unwrap();
    assert_eq!(heads.safe, 102);
    let (rows, _) = store
        .read_logs(chain_id(), &usdc(), range(100, 101), None, 10)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].block_hash, promoted_hash);
    assert_eq!(rows[0].finality, Finality::Safe);
    assert!(
        store
            .unsafe_hashes(chain_id(), range(101, 102))
            .await
            .unwrap()
            .is_empty()
    );
    (engine, registry)
}

#[sqlx::test(migrations = false)]
async fn sparse_logs_cannot_hide_a_fork_at_the_promoted_boundary(pool: PgPool) {
    let (engine, registry) = sparse_fork(&pool, 100).await;
    assert_eq!(
        engine
            .store()
            .follow_halt(chain_id())
            .await
            .unwrap()
            .as_deref(),
        Some("fork reaches promoted follow data")
    );
    assert!(
        metrics_text(&registry)
            .contains("datalens_finality_violations_total{chain=\"ethereum\"} 1")
    );
}

#[sqlx::test(migrations = false)]
async fn sparse_logs_allow_an_unpromoted_tip_to_roll_back(pool: PgPool) {
    let (engine, registry) = sparse_fork(&pool, 102).await;
    let store = engine.store();
    assert_eq!(store.follow_halt(chain_id()).await.unwrap(), None);
    assert_eq!(
        store.list_follow(chain_id()).await.unwrap()[0].head_block,
        100
    );
    assert!(
        !metrics_text(&registry)
            .contains("datalens_finality_violations_total{chain=\"ethereum\"} 1")
    );
}

const CHAINS: [&str; 8] = [
    "ethereum", "base", "arbitrum", "optimism", "polygon", "bsc", "gnosis", "linea",
];

fn watch(chain: &str, dataset: Dataset, selector: Option<LogSelector>) -> WatchRequest {
    WatchRequest {
        chain: ChainName::new(chain).unwrap(),
        dataset,
        selector,
    }
}

/// Two logs groups that cannot batch plus `evm.blocks`: per chain per tick one head call,
/// one reorg check, one `eth_getLogs` per group, and one header batch.
#[sqlx::test(migrations = false)]
async fn eight_chains_in_steady_state_cost_two_plus_groups_plus_one_header_batch(pool: PgPool) {
    let mut mocks = Vec::new();
    let mut chains = Vec::new();
    for (index, name) in CHAINS.iter().enumerate() {
        let mock = FollowChain::spawn(START).await;
        chains.push(follow_chain(name, index as i32 + 1, mock.rpc.url()));
        mocks.push(mock);
    }
    let registry = Registry::new();
    let engine = follow_engine(&pool, chains, follow_settings(), &registry).await;
    for name in CHAINS {
        let watched = engine
            .watch(&caller(), watch(name, Dataset::EvmLogs, Some(usdc())))
            .await
            .unwrap();
        assert_eq!(watched.ttl_ms, 900_000);
        assert_eq!(
            watched.follow,
            FollowInfo {
                from_block: 9_993,
                head_block: None,
                head_hash: None,
                promoted_to: None,
            }
        );
        engine
            .watch(
                &caller(),
                watch(name, Dataset::EvmLogs, Some(any_transfer())),
            )
            .await
            .unwrap();
        engine
            .watch(&caller(), watch(name, Dataset::EvmBlocks, None))
            .await
            .unwrap();
    }

    for (name, mock) in CHAINS.iter().zip(&mocks) {
        let chain = ChainName::new(*name).unwrap();
        engine.tick_once(&chain).await.unwrap();
        mock.advance(2);
        engine.tick_once(&chain).await.unwrap();
    }
    for _ in 0..3 {
        for (name, mock) in CHAINS.iter().zip(&mocks) {
            mock.advance(2);
            let before = mock.requests();
            engine
                .tick_once(&ChainName::new(*name).unwrap())
                .await
                .unwrap();
            assert_eq!(mock.requests() - before, 5, "{name}");
        }
    }

    let text = metrics_text(&registry);
    for name in CHAINS {
        assert!(
            text.contains(&format!("datalens_follow_lag_blocks{{chain=\"{name}\"}} 0")),
            "{text}"
        );
    }
    let mock = &mocks[0];
    let response = engine
        .query(
            &caller(),
            request(
                "ethereum",
                usdc(),
                range(9_993, mock.latest()),
                QueryFinality::SafeToLatest,
            ),
        )
        .await
        .unwrap();
    assert_eq!(response.served, Some(range(9_993, mock.latest())));
    assert_eq!(
        response.segments.last().unwrap().anchor,
        Some(Anchor {
            number: mock.latest(),
            hash: mock.hash(mock.latest()),
        })
    );
}
