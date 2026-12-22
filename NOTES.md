# Notes

Team:  (solo)

**How to run my image:**

Run `docker build -t lab2-node .`, then `docker compose up`.
Run `./test.sh` to execute the full test suite.

**One design decision and why:**

I used a separate outgoing queue for each peer. This allows a node to
answer clients immediately while retrying delivery in the background.
Messages and snapshot markers share the same ordered channel.

**One bug I had, how I found it, and a link to the commit that fixed it:**

The first full test run skipped both snapshot tests. I compared the local
node.py with the completed version and found that the balance endpoint
was missing. I added the snapshot endpoints and marker handling, then
ran the tests again. Both snapshot tests passed, and the full suite
reported 14 passed.

Fix: https://github.com/mirasnur300707-stack/cdc-lab2/commit/0037644cbf1559603bd507cb82fafe0eb0205e53
