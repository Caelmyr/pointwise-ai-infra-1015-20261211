#!/usr/bin/env bash
# End-to-end CLI acceptance for the PrefixDock multi-request failover desk.
# Runs the same sequence documented in README.md against a fresh temp state.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
export PYTHONPATH="$ROOT/src"

WORK="${WORK:-/tmp/prefixdock-walk}"
rm -rf "$WORK"
mkdir -p "$WORK/out"

expect() {
  local file="$1" expr="$2" want="$3" got
  got=$(python3 - "$file" "$expr" <<'PY'
import json
import sys

with open(sys.argv[1], encoding='utf-8') as handle:
    d = json.load(handle)
print(eval(sys.argv[2], {'d': d}))  # noqa: S307 - expressions are authored by this repo
PY
)
  if [ "$got" != "$want" ]; then
    echo "ASSERT FAIL: $expr -> $got (want $want) in $file" >&2
    exit 1
  fi
}

fail_cli() {
  # Run a CLI invocation expected to exit non-zero; capture stderr JSON.
  local out="$1" err="$2"; shift 2
  set +e
  python3 -m prefixdock "$@" >"$out" 2>"$err"
  local rc=$?
  set -e
  if [ "$rc" -eq 0 ]; then
    echo "ASSERT FAIL: expected failure: $*" >&2
    exit 1
  fi
}

MAIN=(python3 -m prefixdock --directory "$WORK/state" --capacity 4)

# ---------------------------------------------------------------- gap capture
python3 -m prefixdock --directory "$WORK/gap-state" ingest gap-evac \
  examples/gap.kv --chunk 1 >"$WORK/out/gap-ingest.json"
expect "$WORK/out/gap-ingest.json" "d['stats']['frames']" "13"
expect "$WORK/out/gap-ingest.json" "d['stats']['faults']" "1"
python3 -m prefixdock --directory "$WORK/gap-state" positions gap-evac 1 \
  >"$WORK/out/gap-pos.json"
expect "$WORK/out/gap-pos.json" "(len(d['positions']), d['positions'][0]['pages'])" "(1, 2)"
expect "$WORK/out/gap-pos.json" "(d['positions'][0]['start'], d['positions'][0]['stop'])" "(0, 130)"
fail_cli "$WORK/out/gap-4.out" "$WORK/out/gap-4.err" \
  --directory "$WORK/gap-state" handoff gap-4 gap-evac 1 --minimum 4
grep -q 'too short' "$WORK/out/gap-4.err"
python3 -m prefixdock --directory "$WORK/gap-state" handoff gap-ok gap-evac 1 \
  >"$WORK/out/gap-ticket.json"
expect "$WORK/out/gap-ticket.json" "d['ticket']['pages']" "2"
expect "$WORK/out/gap-ticket.json" "d['ticket']['start']" "0"
expect "$WORK/out/gap-ticket.json" "d['prefix']['proof'] == 'f5c8f06f738cd325b70a02db0b859d0b6303de24ada4812a50cf4656a83fc6db'" "True"
python3 -m prefixdock --directory "$WORK/gap-state" pool-check \
  >"$WORK/out/gap-check.json"
expect "$WORK/out/gap-check.json" "d['issued']" "1"

# ------------------------------------------------------- complete multi-turn
"${MAIN[@]}" ingest evacuation examples/complete.kv --chunk 1 >"$WORK/out/ingest.json"
"${MAIN[@]}" positions evacuation 1 >"$WORK/out/pos-s1.json"
expect "$WORK/out/pos-s1.json" "','.join(str(r['pages']) for r in d['positions'])" "2,4"
expect "$WORK/out/pos-s1.json" "[(r['start'], r['stop']) for r in d['positions']] == [(0, 130), (0, 230)]" "True"
"${MAIN[@]}" positions evacuation 2 >"$WORK/out/pos-s2.json"
expect "$WORK/out/pos-s2.json" "(d['positions'][0]['pages'], d['positions'][0]['start'], d['positions'][0]['stop'])" "(2, 246, 376)"

"${MAIN[@]}" batch-preview examples/turn.json >"$WORK/out/batch-preview.json"
expect "$WORK/out/batch-preview.json" "d['summary']['would_start']" "1"
expect "$WORK/out/batch-preview.json" "d['summary']['waiting']" "1"

"${MAIN[@]}" handoff-batch examples/turn.json >"$WORK/out/batch1.json"
expect "$WORK/out/batch1.json" "d['replayed']" "False"
expect "$WORK/out/batch1.json" "(d['summary']['started'], d['summary']['waiting'], d['summary']['denied'])" "(1, 1, 0)"
expect "$WORK/out/batch1.json" "(d['summary']['slot_pages'], d['summary']['wait_pages'], d['summary']['recompute_pages'])" "(4, 2, 0)"
expect "$WORK/out/batch1.json" "next(x for x in d['dispositions'] if x['job']=='recoveryA')['ticket']['counter']" "1"
expect "$WORK/out/batch1.json" "(lambda a: (a['state'], a['ticket']['start'], a['ticket']['pages']))(next(x for x in d['dispositions'] if x['job']=='recoveryA'))" "('started', 0, 4)"
expect "$WORK/out/batch1.json" "(lambda b: (b['state'], b['wait_pages'], b['ticket'] is None))(next(x for x in d['dispositions'] if x['job']=='recoveryB'))" "('waiting', 2, True)"
expect "$WORK/out/batch1.json" "next(x for x in d['dispositions'] if x['job']=='recoveryA')['position']['digest'] == '316ac4a81f941bcbafeb4f786f50de46369bbc3e97a9240b535d6915544667f8'" "True"

# Identical resubmission must replay the journal, not allocate again.
"${MAIN[@]}" handoff-batch examples/turn.json >"$WORK/out/batch2.json"
expect "$WORK/out/batch2.json" "d['replayed']" "True"
"${MAIN[@]}" pool-check >"$WORK/out/pc1.json"
expect "$WORK/out/pc1.json" "(d['issued'], d['occupied'], d['free'])" "(1, 4, 0)"

# Release T1, restart (each CLI call is a fresh process), same task id -> T2.
"${MAIN[@]}" release recoveryA >"$WORK/out/rel1.json"
expect "$WORK/out/rel1.json" "d" "{'job': 'recoveryA', 'released': True}"
"${MAIN[@]}" handoff recoveryA evacuation 1 >"$WORK/out/t2.json"
expect "$WORK/out/t2.json" "(d['ticket']['counter'], d['ticket']['start'], d['ticket']['pages'])" "(2, 0, 4)"
expect "$WORK/out/t2.json" "d['prefix']['proof'] == '316ac4a81f941bcbafeb4f786f50de46369bbc3e97a9240b535d6915544667f8'" "True"

# Late release callback for the OLD ticket must leave T2 and its slots intact.
"${MAIN[@]}" release recoveryA --ticket 1 >"$WORK/out/stale.json"
expect "$WORK/out/stale.json" "(d['released'], d['reason'], d['active_counter'])" "(False, 'stale_ticket', 2)"
"${MAIN[@]}" pool >"$WORK/out/pool-stale.json"
expect "$WORK/out/pool-stale.json" "[(t['job'], t['counter'], t['start'], t['pages']) for t in d['active']]" "[('recoveryA', 2, 0, 4)]"

# Genuine return of the new ticket, then the waiting stream-2 restorer claims.
"${MAIN[@]}" release recoveryA --ticket 2 >"$WORK/out/rel2.json"
expect "$WORK/out/rel2.json" "(d['released'], d['reason'])" "(True, 'released')"
"${MAIN[@]}" handoff recoveryB evacuation 2 >"$WORK/out/t3.json"
expect "$WORK/out/t3.json" "(d['ticket']['counter'], d['ticket']['start'], d['ticket']['pages'])" "(3, 0, 2)"
expect "$WORK/out/t3.json" "d['prefix']['proof'] == 'fbe672976ac32010fe527d8a0843771d9f108dd8ba77f758a5a9c2b23a15a1eb'" "True"
"${MAIN[@]}" pool-check >"$WORK/out/pc3.json"
expect "$WORK/out/pc3.json" "(d['issued'], d['occupied'], d['free'])" "(3, 2, 2)"

# ------------------------------------------------------- parallel alternative
python3 -m prefixdock --directory "$WORK/par-state" ingest evacuation \
  examples/complete.kv >"$WORK/out/par-ingest.json"
python3 -m prefixdock --directory "$WORK/par-state" handoff-batch \
  examples/turn-parallel.json >"$WORK/out/par.json"
expect "$WORK/out/par.json" "(d['summary']['started'], d['summary']['recompute_pages'], d['summary']['slot_pages'])" "(2, 2, 4)"
expect "$WORK/out/par.json" "(lambda a: (a['ticket']['start'], a['ticket']['pages'], a['ticket']['counter'], a['recompute_pages'], a['tail_positions']))(next(x for x in d['dispositions'] if x['job']=='recoveryA'))" "(0, 2, 1, 2, [2, 3])"
expect "$WORK/out/par.json" "(lambda b: (b['ticket']['start'], b['ticket']['counter']))(next(x for x in d['dispositions'] if x['job']=='recoveryB'))" "(2, 2)"

# ------------------------------------------------------------- type 5 wire
python3 -m prefixdock sample "$WORK/genpages.kv" --gen >"$WORK/out/sample-gen.json"
expect "$WORK/out/sample-gen.json" "d['records']" "18"
python3 -m prefixdock --directory "$WORK/gen-state" ingest genx "$WORK/genpages.kv" \
  >"$WORK/out/gen-ingest.json"
expect "$WORK/out/gen-ingest.json" "d['page_outcomes']" "{'conflict': 1, 'fill': 6, 'foreign': 3, 'replay': 1}"
expect "$WORK/out/gen-ingest.json" "sorted((r['stream'], r['generation'], r['pages']) for r in d['positions'])" "[(1, 1, 2), (1, 1, 4), (1, 2, 1)]"
expect "$WORK/out/gen-ingest.json" "d['stats']['genpage']" "6"

echo "ACCEPTANCE OK: $WORK"
