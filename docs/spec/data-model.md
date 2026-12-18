# Data model

Purpose: Invariants the PostgreSQL schema and engine keep.

Read when: Changing migrations, coverage, follow, or reorg behavior.

Does not cover: HTTP field names (`docs/spec/http-api.md`).

Authority: `crates/store/migrations/0001_init.sql`, `0002_unsafe_rows.sql`, `0003_follow_finality_and_halt.sql`, `0004_follow_promoted_hash.sql`, `crates/engine/src/query.rs`, `crates/engine/src/follow.rs`, `crates/engine/src/reorg.rs`.

## Tables

- `chains` maps `chain_id` to a name. `evm_logs` and `evm_blocks` are partitioned by `chain_id`.
- `selectors` stores the canonical key of an `evm.logs` filter or the single `evm.blocks` selector.
- `coverage` is an `int8range` per selector at finality `safe` (2) or `finalized` (3). Ranges for one selector do not overlap (`EXCLUDE` gist).
- `evm_logs` primary key is `(chain_id, block_number, log_index)`. Address reads use `evm_logs_address_idx` on `(chain_id, address, block_number, log_index)`.
- `evm_blocks` primary key is `(chain_id, number)`.
- `fill_jobs` dedupe one chunk: the same selector and aligned block span share one job.
- `follow_progress` tracks `head_block` / `head_hash` and `promoted_to` / `promoted_hash` per selector. A fresh selector has no promoted hash. Older rows without a matching head hash use stored durable block and log hashes until the next promotion.
- `subscriptions` are the watch set. Expiry stops follow. Durable coverage remains.
- `chains.follow_halted_at` stays set across restarts until `POST /v1/admin/follow/resume`.

## Finality

- Rows at or below the safe head can be promoted. Promotion updates `finality`, merges coverage and saves the promoted boundary hash atomically. When an empty log block lacks a stored hash, follow fetches its header once per distinct new boundary per tick.
- Rows above safe stay `unsafe` and are the hot tail. A hot query segment's anchor is the follow head hash.
- Unsafe rows at or below the retention horizon are deleted. Durable rows are not.

## Reorg

- Each follow tick checks the unpromoted head hash with one `eth_getBlockByNumber`.
- A fork deletes unsafe rows and rewinds `follow_progress` to replay everything after the last verified common block, including gaps that previously held no logs. `promoted_to` does not move backward.
- If a fork leaves no verified common block at or above a legacy promotion with a missing boundary hash, follow halts until operator review. Only confirmed conflicts count as finality violations.
- A fork at or below the highest block promoted by any follow selector on the chain is a finality violation. Follow for that chain halts and the halt is persisted. A selector's initial `from_block - 1` marks no promotion. The replacement chain's safe head can advance past an unpromoted fork without causing a violation.

## Fill

- A cold query enqueues aligned chunks of `chunk_blocks`. Workers fetch each chunk once and insert rows plus coverage.
- A second query of a fully covered range does not call `eth_getLogs`.
