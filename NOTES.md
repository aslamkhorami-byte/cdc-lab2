# Notes

Team: Mohammad Aslam Khorami (IT-2401) - Solo

**How to run my image:**

Run these commands from the cloned repository:

```bash
IMAGE=ghcr.io/aslamkhorami-byte/cdc-lab2:$(git rev-parse HEAD) docker compose up -d
```

To run the local tests:

```bash
./test.sh
```

**One design decision and why:**

The program uses a separate FIFO queue and background worker for
each peer. This allows a node to respond immediately without
waiting for another node. If the network is interrupted, the
worker retries delivery. Unique message IDs prevent duplicates.
FIFO delivery also keeps transfers and snapshot markers in order.

**One bug I had, how I found it, and a link to the commit that fixed it:**

During the initial Part 1 test, the POST /say endpoint returned
HTTP 404 because it was not implemented in the starter server.
This was an expected initial failure. After implementing message
handling and Lamport clocks, all three Part 1 tests passed.

Fix: https://github.com/aslamkhorami-byte/cdc-lab2/commit/ec1f9b2

**Final local test results:**

All 14 tests passed, including the optional Chandy-Lamport
snapshot tests.
