# Notes

Team:  (solo)

**How to run my image:**

Run docker build -t lab2-node . and docker compose up.
Run ./test.sh to execute the tests.

**One design decision and why:**

I used a separate outgoing queue for each peer. This allows the node
to respond immediately while retrying delivery in the background.
Snapshot markers and transfers use the same ordered queues.

**One bug I had, how I found it, and a link to the commit that fixed it:**

The snapshot tests were skipped because the local node.py lacked
the balance endpoint. I checked the file and updated it with the
snapshot implementation. The full test suite then passed all 14 tests.

Fix: https://github.com/mirasnur300707-stack/cdc-lab2/commit/ba1359e2a7dc470612f21885eb18d1054c19fcfa
