# Failover control plane

The packet decoder reads a fixed header and a capped body, updates absolute byte positions and validates transport CRC. The page book retains digests and ranges per session and distinguishes byte-identical retransmissions from position conflicts. Seals verify the page digests in logical position order. A stream may provide a partial seal even if a longer suffix is incomplete. `index` and `frame-range` inspect raw frame boundaries.

The registry snapshots an export under its checked identifier and digest. Its file installation uses an exclusive same-filesystem link after the staging data is synced. Identical imports are idempotent. Existing export names cannot be rebound. `verify-exports` checks the files, `compare` compares candidate coverage, and `stats` summarizes loss and bytes by layout.

The slot ledger uses an immediate SQLite transaction to check existing jobs and assign contiguous ranges. A repeated matching job keeps its existing range and counter. The restorer verifies source ID, stream, layout and minimum count before allocation. Its grant proof binds the full sealed-prefix identity. The consumer uses the destination slot range and the source digest to restore bytes from the producer. `pool-check` checks aggregate pool accounting.
