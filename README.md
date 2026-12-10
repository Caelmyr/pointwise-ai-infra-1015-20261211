# PrefixDock

## Local Python 3.11

```sh
PYTHONPATH=src python3 -m unittest discover -s tests -v
PYTHONPATH=src python3 -m prefixdock demo
PYTHONPATH=src python3 -m prefixdock bench --pages 1000
PYTHONPATH=src python3 -m prefixdock fuzz --runs 10
```

## Worker failover

PrefixDock indexes a worker's sealed inference prefixes and leases page slots for recovery. The worker's runtime owns the original page bytes. The control plane returns source ranges, the verified digest and destination ranges.

```sh
export PYTHONPATH=src
python3 -m prefixdock ingest evacuation examples/complete.kv --chunk 1
python3 -m prefixdock preview recoveryA evacuation 1
python3 -m prefixdock handoff recoveryA evacuation 1
python3 -m prefixdock pool
python3 -m prefixdock release recoveryA
python3 -m prefixdock listen
```

Set `--directory DIR` before the operation to isolate exports and pool state. `--capacity COUNT` sets this pool's fixed page budget on creation. `GET /routes` lists API endpoints.

## Optional Docker Compose

Run `docker compose up --build` to expose the HTTP service on localhost.
