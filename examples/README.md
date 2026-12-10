`complete.kv` seals stream 1 at pages 2 and 4, then seals stream 2 at page 2. `gap.kv` repeats stream 1 page 2 in place of page 3. The two captures have equal lengths (392 bytes) and frame counts (13). Recreate them with the local `sample` subcommand, with `--gap` for the second capture.

`turn.json` and `turn-parallel.json` are joint turn requests for `python3 -m prefixdock handoff-batch`: the first uses the `tail-first` policy (stream 1 takes its four-page seal, stream 2 waits in the four-slot desk), the second uses `parallel` (both streams take two pages and stream 1 records two recomputed tail pages).

`genpages.kv` is not shipped; generate the type-5 (`GENPAGE`) classification scenario with:

```sh
PYTHONPATH=../src python3 -m prefixdock sample genpages.kv --gen
```

It contains generation-1 seals at pages 2 and 4, a new generation-2 `OPEN`, current-generation type-5 fill/replay/conflict frames, and stale generation-1 type-5 retransmissions arriving after the new open.
