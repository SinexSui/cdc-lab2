# Notes

Team: Temerlan Bazarbaev, MCS 2502 (solo)

**How to run my image:**

    export IMAGE=ghcr.io/sinexsui/cdc-lab2:<full commit SHA>
    docker compose up -d
    curl localhost:8001/health

The three nodes answer on ports 8001, 8002 and 8003. `docker compose down` stops them.

**One design decision and why:**

Every node has one queue and one background thread per peer. The thread repeats the first message
until the peer confirms it, and only then sends the next one. So a client gets an answer at once even
when a peer cannot be reached, nothing is lost during a partition, and messages between two nodes keep
their order. The Chandy-Lamport snapshot needs exactly this order. A retry can deliver a message twice,
so every message has a number and the receiver ignores numbers it already has.

**One bug I had, how I found it, and a link to the commit that fixed it:**

`POST /transfer` accepted a negative amount. A transfer of -500 from node-a to node-b took 500 from
node-b: the balances became 1500 and 500. All tests were green, because they only send positive amounts.
The bug was found in a review of the code. Now a non-positive amount gets status 400 and the balances do not change.
Fix: https://github.com/SinexSui/cdc-lab2/commit/4f17471
