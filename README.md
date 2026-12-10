# PrefixDock

PrefixDock indexes a worker's sealed inference KV prefixes and leases contiguous
page slots to recovery processes. The worker's runtime owns the original page
bytes: PrefixDock verifies seals over absolute byte ranges of the export and
returns verifiable recovery positions (seal identity, digest, source byte
window and per-page frame ranges) together with allocation tickets (destination
slot span and a monotone ticket counter).

## Local Python 3.11

```sh
PYTHONPATH=src python3 -m unittest discover -s tests -v
PYTHONPATH=src python3 -m prefixdock demo
PYTHONPATH=src python3 -m prefixdock bench --pages 1000
PYTHONPATH=src python3 -m prefixdock fuzz --runs 10
```

No third-party dependencies; the slot ledger and batch journal are SQLite.

## Worker failover (single stream, unchanged)

```sh
export PYTHONPATH=src
python3 -m prefixdock ingest evacuation examples/complete.kv --chunk 1
python3 -m prefixdock preview recoveryA evacuation 1
python3 -m prefixdock handoff recoveryA evacuation 1
python3 -m prefixdock pool
python3 -m prefixdock release recoveryA
python3 -m prefixdock listen
```

Set `--directory DIR` before the operation to isolate exports and pool state.
`--capacity COUNT` sets this pool's fixed page budget on creation (the receiving
desk below has exactly **four** page slots). `GET /routes` lists API endpoints.

## Multiple verified seal positions

One generation can carry several independently verified prefixes.
`examples/complete.kv` seals stream 1 at **2 and 4 pages** and stream 2 at
**2 pages**; every position keeps its own OPEN→SEAL byte window and the
absolute frame range of each covered page. Candidates are identical for
byte-by-byte (`--chunk 1`), fixed-block and irregular splits and for one whole
file read (covered by the split-invariance regression tests).

```sh
export PYTHONPATH=src
W=/tmp/prefixdock-walk
rm -rf "$W"
python3 -m prefixdock --directory "$W/state" ingest evacuation examples/complete.kv --chunk 1

python3 -m prefixdock --directory "$W/state" positions evacuation 1
# -> positions: (generation 1, pages 2, [0,130], digest f5c8f06f…)
#                (generation 1, pages 4, [0,230], digest 316ac4a8…)
python3 -m prefixdock --directory "$W/state" positions evacuation 2
# -> (generation 1, pages 2, [246,376], digest fbe67297…)
python3 -m prefixdock --directory "$W/state" position evacuation 1 4
# -> the four page_ranges with absolute start/stop offsets and page hashes
```

`positions EXPORT [STREAM]` lists every verified position;
`position EXPORT STREAM PAGES [--generation G]` shows one with its page ranges;
`events EXPORT` shows the page-arrival classification counters and bounded
event log.

## Joint request entry for one turn (four slots)

The joint entry takes a JSON turn request with one item per recovery process
and a scheduling policy. It first checks every item against all verified
positions (layout, minimum seal length, exact requested position), then assigns
contiguous slots through the same SQLite ticket ledger and records per-stream
disposition: `started` (real ticket), `waiting` (eligible but no contiguous span
this turn, with the page count it waits for) or `denied` (bad layout, no
complete seal, or more pages than the physical pool).

Two policies are implemented:

- `tail-first` (**default, used by the walkthrough**): each stream takes its
  fullest verified prefix, so stream 1's four-page seal needs **no tail
  recompute**; the four slots are given to `recoveryA` (stream 1, pages 4,
  slots `[0,4)`), and `recoveryB` (stream 2, pages 2) waits. This minimizes
  recompute work and starts the stream with two verified positions first;
  stream 2 starts on the next release.
- `parallel`: each stream takes its shortest qualifying seal (both get 2
  pages, slots `[0,2)` and `[2,4)`), so both recovery processes start at
  once; `recoveryA` is recorded with `recompute_pages: 2` and
  `tail_positions: [2, 3]` against the four-page evidence. This trades tail
  recomputation for parallelism.

The choice is encoded in `examples/turn.json` and `examples/turn-parallel.json`.

### Run the actual multi-request handoff

```sh
export PYTHONPATH=src
W=/tmp/prefixdock-walk
rm -rf "$W"; mkdir -p "$W"

python3 -m prefixdock --directory "$W/state" ingest evacuation examples/complete.kv --chunk 1

# Read-only forecast: who would start and who would wait.
python3 -m prefixdock --directory "$W/state" batch-preview examples/turn.json

# The joint entry: real tickets + the turn ledger.
python3 -m prefixdock --directory "$W/state" handoff-batch examples/turn.json \
  | tee "$W/batch.json"
# summary: started=1 waiting=1 denied=0 slot_pages=4 wait_pages=2
# recoveryA: state=started ticket counter=1 start=0 pages=4,
#            position pages=4 source_range=[0,230] digest=316ac4a8…
# recoveryB: state=waiting wait_pages=2 reason=no contiguous page range available,
#            position pages=2 source_range=[246,376] digest=fbe67297…

python3 -m prefixdock --directory "$W/state" pool
# active: [{job: recoveryA, start: 0, pages: 4, counter: 1}]  spare: 0
python3 -m prefixdock --directory "$W/state" pool-check
# {"issued": 1, "occupied": 4, "free": 0}

# Re-submitting the identical turn is a journal replay: same tickets, no new grant.
python3 -m prefixdock --directory "$W/state" handoff-batch examples/turn.json
# replayed: true; pool-check still issued=1
```

`handoff-batch REQUEST.json` (alias `batch`) is idempotent per batch identifier:
a repeated identical request returns the recorded dispositions and ticket
counters; reusing a batch id with a different request is rejected.

### Release, restart, stale callback, and the next claimant

Every CLI invocation is a fresh process reopening `$W/state/failover.db`, so the
following also demonstrates process restart persistence. Ticket counters are
monotone and every release callback can name the exact ticket (`--ticket N`).

```sh
# Return ticket T1 (job-scoped release frees all four slots).
python3 -m prefixdock --directory "$W/state" release recoveryA
# {"job": "recoveryA", "released": true}

# Restarted process, SAME task identifier -> a new ticket T2 (counter 2).
python3 -m prefixdock --directory "$W/state" handoff recoveryA evacuation 1 \
  | tee "$W/t2.json"
# ticket counter=2 start=0 pages=4; same four-page proof binding.

# The handoff desk then receives the OLD ticket's release callback (counter 1).
# It must be ignored: T2 and its slots are preserved.
python3 -m prefixdock --directory "$W/state" release recoveryA --ticket 1
# {"released": false, "reason": "stale_ticket",
#  "presented_counter": 1, "active_counter": 2, "job": "recoveryA"}
python3 -m prefixdock --directory "$W/state" pool
# active: [{job: recoveryA, start: 0, pages: 4, counter: 2}]

# Truly return the NEW ticket (counter 2).
python3 -m prefixdock --directory "$W/state" release recoveryA --ticket 2
# {"released": true, "reason": "released", "released_counter": 2, …}
python3 -m prefixdock --directory "$W/state" pool-check
# {"issued": 2, "occupied": 0, "free": 4}

# The stream-2 restorer that waited in the turn is the next legal claimant.
python3 -m prefixdock --directory "$W/state" handoff recoveryB evacuation 2
# ticket counter=3 start=0 pages=2, bound to digest fbe67297… / range [246,376]
python3 -m prefixdock --directory "$W/state" pool-check
# {"issued": 3, "occupied": 2, "free": 2}
```

The same sequence is available over HTTP: `POST /handoff-batch`,
`POST /batch-preview`, `GET /positions`, and `POST /release?job=J&ticket=N`
(or a JSON body `{"job": J, "ticket": N}`).

### Alternative policy: both processes start, stream 1 recomputes its tail

```sh
python3 -m prefixdock --directory "$W/par" ingest evacuation examples/complete.kv
python3 -m prefixdock --directory "$W/par" handoff-batch examples/turn-parallel.json
# summary: started=2 recompute_pages=2 slot_pages=4 spare=0
# recoveryA: ticket start=0 pages=2 counter=1; recompute_pages=2;
#            tail_positions=[2,3]; recompute_evidence.pages=4 (digest 316ac4a8…)
# recoveryB: ticket start=2 pages=2 counter=2
```

## `examples/gap.kv`: same bytes, replayed middle page, tail hole

`gap.kv` and `complete.kv` are both 392 bytes / 13 frames. In `gap.kv` stream 1
re-sends page position 2 (same bytes) in place of page 3, leaving a tail hole at
position 3; the length-4 SEAL cannot cover a unique contiguous prefix and is
recorded as a fault, while the independently verified **2-page** prefix stays
usable.

```sh
export PYTHONPATH=src
G=/tmp/prefixdock-gap
rm -rf "$G"
python3 -m prefixdock --directory "$G" ingest gap-evac examples/gap.kv --chunk 1
python3 -m prefixdock index examples/gap.kv --chunk 1 \
  | python3 -c 'import json,sys; rows=json.load(sys.stdin); print(len(rows), rows[-1]["stop"])'
# 13 392  (13 frames; the last frame ends at the whole capture length)

python3 -m prefixdock --directory "$G" positions gap-evac 1
# only (generation 1, pages 2, [0,130]) — no 4-page position

# Asking for a 4-page ticket fails BEFORE any slot counter is spent:
python3 -m prefixdock --directory "$G" handoff gap-4 gap-evac 1 --minimum 4
# stderr: {"error": "too short"}   (exit 1)
python3 -m prefixdock --directory "$G" pool-check
# {"issued": 0, "occupied": 0, "free": 4}

# The verified 2-page position still issues a real ticket:
python3 -m prefixdock --directory "$G" handoff gap-ok gap-evac 1
# ticket pages=2 start=0 counter=1; prefix proof f5c8f06f… (same prefix
# digest as the 2-page seal in complete.kv)
python3 -m prefixdock --directory "$G" verify-ticket gap-ok gap-evac 1
# {"job": "gap-ok", "matches": true, "counter": 1, "pages": 2}
```

## Type 5: generation-bearing pages (`GENPAGE`)

Wire type `5` is a page frame whose header `number` is the **local position**
and whose payload is `unsigned big-endian generation (4 bytes)` followed by a
tensor page of the same length as a type-2 `PAGE`. A type-5 historical
retransmission may arrive after a newer `OPEN`; it is classified against the
carried generation and never touches the live session's continuity evidence.

Each page arrival is classified as one of:

- `fill` — a missing position in the live generation is stored and contiguity
  advances;
- `replay` — the same position with identical bytes (duplicate counted, first
  proof retained);
- `conflict` — the same position with different bytes (first bytes and the
  sealed prefix are preserved; the frame is recorded as an error sample);
- `foreign` — the embedded generation is not the live generation (late replay
  of an archived generation is annotated `archived_replay`; unknown generations
  as `foreign_generation`).

Corrupt frames and failed seals only populate the bounded `errors` sample; they
never provide continuity and never invalidate an already sealed shorter prefix.
All offsets are absolute frame offsets in the export (never buffer-relative
positions), and retained event/error samples are budget-capped.

A deterministic 18-frame scenario exercising all four outcomes is generated by
the `sample --gen` fixture:

```sh
export PYTHONPATH=src
rm -f /tmp/genpages.kv
python3 -m prefixdock sample /tmp/genpages.kv --gen
# {"records": 18, "bytes": 540, ...}
python3 -m prefixdock --directory /tmp/pd-gen ingest genx /tmp/genpages.kv
# page_outcomes: {"fill": 6, "replay": 1, "conflict": 1, "foreign": 3}
# positions: stream 1 -> (gen 1, pages 2), (gen 1, pages 4), (gen 2, pages 1)
# stats.genpage == 6; stats.faults == 1 (the conflicting current-gen page)
python3 -m prefixdock --directory /tmp/pd-gen events genx
```

The scenario contains generation 1 seals at 2 and 4 pages followed by a new
generation-2 `OPEN`, a current-generation type-5 fill/replay/conflict sequence,
and stale generation-1 type-5 retransmissions after the new `OPEN`. The
generation-2 one-page seal still verifies through the conflict and foreign pages.

## Regression

```sh
PYTHONPATH=src python3 -m unittest discover -s tests -v
# 77 tests, including:
#   tests/test_genpage.py      type-5 framing, four-way classification,
#                              post-OPEN foreign replays, split invariance,
#                              shipped examples and the gap tail hole
#   tests/test_joint_desk.py   tail-first/parallel batch accounting, journal
#                              idempotency, denials/over-capacity, the
#                              release/restart/stale-callback/next-claim flow
#                              over CLI and HTTP, and ledger counter semantics

bash scripts/acceptance.sh
# Full CLI walkthrough of every command above against a fresh /tmp state:
# gap rejection + 2-page grant, complete joint handoff, ticket accounting,
# stale callback preservation, new-ticket return, next claimant, parallel
# policy and the type-5 fixture. Prints ACCEPTANCE OK on success.
```

## Optional Docker Compose

Run `docker compose up --build` to expose the HTTP service on localhost:21301
(the container serves `listen --bind 0.0.0.0` with `/state` as the directory).

## HTTP summary

`GET /healthz`, `GET /routes`, `POST /exports?export=NAME` (binary body),
`GET /exports?export=NAME`, `GET /positions?export=NAME[&stream=N]`,
`GET /position?export=NAME&stream=N&pages=P[&generation=G]`,
`GET /events?export=NAME`, `POST /handoff`, `POST /handoff-batch`,
`POST /batch-preview`, `POST /release?job=NAME[&ticket=COUNTER]` (also JSON
body), `GET /pool`.
