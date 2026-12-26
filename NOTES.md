# Lab 2: Logical Clocks

Team: Yasmin Aitimbetova, Aruzhan Seitkan

## How to run our image

From the repository directory, run:

```bash
export IMAGE="ghcr.io/smnxie/cdc-lab2:$(git rev-parse HEAD)"
docker pull "$IMAGE"
docker compose up -d
```

To run all tests:

```bash
./test.sh
```

## Design decision and why

We use vector clocks to preserve concurrent versions
in the replicated key-value store. Background retries
allow nodes to continue working during network partitions.

For the Chandy-Lamport snapshot, we use FIFO queues
for transfers and markers. This preserves message order
and ensures that recorded balances plus money in flight
equal 3000.

## Bug and fix

During initial integration, the key-value store endpoints
returned HTTP 404 because their handlers were missing.
The Part 4 tests exposed the problem.

We fixed it by implementing GET and PUT handlers,
vector-clock version comparison and background replication.

Fix: https://github.com/smnxie/cdc-lab2/commit/d7993dd

## Test results

All 14 tests passed locally in 24.23 seconds.
