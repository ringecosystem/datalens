alter table follow_progress add column promoted_hash bytea;

update follow_progress set promoted_hash = head_hash
where promoted_to >= from_block and promoted_to = head_block
  and head_hash <> decode(repeat('00', 32), 'hex');
