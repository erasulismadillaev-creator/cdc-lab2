# Notes

Team: Daniyal Shaken, IT-2408 (solo)

**How to run my image:**

The image tag is the full SHA of the commit. In a clone of this repository, on branch `main`:

```bash
IMAGE=ghcr.io/erasulismadillaev-creator/cdc-lab2:$(git rev-parse HEAD) docker compose up
curl -X POST localhost:8001/say -d '{"text": "hi"}'     # node-a
curl localhost:8003/log                                 # node-c shows the message
```

**One design decision and why:**

Every node has one queue and one sender thread per peer, and chat, store, money and snapshot markers all go
through it. The sender repeats a message until the peer confirms it, and only then sends the next one. Messages are
numbered, so the receiver can ignore a repeated one. This gives a channel that loses nothing, repeats nothing and
keeps the order. The Chandy-Lamport snapshot needs exactly that: when a marker arrives, all money sent before it has
already arrived. A client never waits for the network, and a cut peer does not slow down the other one.
The price: a channel sends one message at a time, so it is slower than sending in parallel.

**One bug I had, how I found it, and a link to the commit that fixed it:**

After a restart, a node's messages never reached the others. It numbered them from 1 again, and the peers still
remembered the old, larger number, so they confirmed the new messages but threw them away as duplicates. The lab tests
never restart a node. The bug showed up when reading the duplicate check again, and a small script confirmed it: send
three messages, kill node-a, start it again, send one more, look at the log of node-b. Now every start has a random run
id and duplicates are counted per run:
[58d8856](https://github.com/erasulismadillaev-creator/cdc-lab2/commit/58d88566099d6e229baea509878664476b2766af).
What is still lost in a restart: the node's own log, store and clocks, because all data is in memory.
