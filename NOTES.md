# Notes

Team: Adil Orynbekov, Bolatkhankyzy Tangnur

**How to run our image:**

The Docker image is published to GitHub Container Registry after successful CI tests on the main branch.

Replace COMMIT_SHA with the full commit SHA.

docker pull ghcr.io/adilorynbekov/cdc-lab2:COMMIT_SHA

docker run --rm -p 8000:8000 ghcr.io/adilorynbekov/cdc-lab2:COMMIT_SHA

**One design decision and why:**

We used a unique ID for every chat message. Each node keeps a set of received message IDs. If a message arrives again, the node does not add it to the log twice. This prevents duplicate messages when the network fails and messages are sent again.

**One bug we had, how we found it, and a link to the commit that fixed it:**

During Part 1, all three tests failed because the POST /say endpoint returned HTTP 404. We found the problem by reading the pytest output. We implemented the endpoint and reliable message delivery in node.py. After the fix, all three Part 1 tests passed.

Fix: https://github.com/adilorynbekov/cdc-lab2/commit/c27bab4
