# Notes

Team: Kusherov Ulykpan, IT-2406 (solo)

**How to run my image:**

```bash
docker build -t lab2-node .
IMAGE=lab2-node ./test.sh          # all parts, or: ./test.sh -k part1
```

Public fork: https://github.com/Ulyqq/cdc-lab2

On GitHub, the `publish` job pushes the image to
`ghcr.io/ulyqq/cdc-lab2:<full-commit-sha>` after the tests pass on `main`. The package is public;
it can be pulled without logging in to `ghcr.io`:

```bash
docker pull ghcr.io/ulyqq/cdc-lab2:<full-commit-sha>
```

**One design decision and why:**

Every `(peer, channel kind)` pair has one FIFO queue and one background worker thread. The worker keeps
retrying the head message with a 1-second HTTP timeout until the peer answers 200. Chat messages are deduplicated
by ID, transfers by transfer ID, and KV versions are merged idempotently, so retries never double-apply anything.
Keeping transfers and snapshot markers in the same FIFO bank channel preserves the channel ordering that
Chandy-Lamport needs, and keeping all network I/O out of HTTP handlers means `/say`, `PUT /kv/<key>` and
`POST /transfer` answer immediately even while a peer is cut off.

**One bug I had, how I found it, and a link to the commit that fixed it:**

After implementing Part 6, `POST /transfer` returned HTTP 500. Running `pytest -k part6` showed
`POST /transfer on node-a: HTTP 500`; the traceback in the container came from `local_transfer`, where
`bank_balance -= amount` made Python treat `bank_balance` as a local variable because the function was missing
`global bank_balance`. I added the declaration and Part 6 passed.

Commit with the fix: [5a5de8c](../../commit/5a5de8c3d59da7da41f7b8b453113725a3e7a656)
