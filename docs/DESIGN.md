# Design

This explains why the exchange is built the way it is, and what it does not do.

## One order, step by step

1. The gateway reads the message from TCP and checks its framing. It takes the account from
   the connection's logon, never from the message.
2. It puts a 64-byte `Command` in the queue of the shard that owns the symbol.
3. The shard takes everything that is waiting, up to 256 commands. It numbers them, adds
   checksums, writes them to the journal in one write, and calls `fdatasync` once.
4. **Now the commands are accepted.** The shard runs each one through `ShardCore`: check the
   fields, check risk, match.
5. Reports go back through the gateway to the owners, on both sides of each trade. Market data
   goes to the publisher thread.

## Decisions

### Rules without I/O

`ShardCore::process(command, sink)` reads no clock, uses no randomness and starts no thread.
The state is a pure function of the list of commands. That one property gives three things:

- **Recovery** is running the journal through the same code again.
- **Tests** can compare every report with a second implementation.
- **The feed** has the same sequence numbers after a restart, because the same events come out.

Risk checks are inside it too, so positions are correct after recovery without extra work. The
cost is that limits are per account *and symbol*. A limit across all symbols would need shared
state between shards.

### Journal first, then match, in batches

If the shard matched first and wrote later, a crash could lose a trade that a client had already
seen. So the write comes first. One `fdatasync` for each command would be slow, so the batch is
whatever arrived during the last flush (group commit). When the disk is slower, batches get
larger.

After a crash, the last batch may be on disk only in part, with later records present and earlier
ones missing. Recovery keeps everything before the first bad record and cuts off the rest. That
is safe because no report about that batch had been sent. If good records exist more than one
batch *after* a bad one, it is not a torn write but damage, and the engine refuses to start.

A failed `fdatasync` stops the engine. After such a failure Linux may drop the unsaved pages, so
trying again could report success for data that is gone.

### Order book

- **An array slot per price level**, so finding a level is one calculation. The price range is
  fixed at the start.
- **A bitmap of active levels.** When the best level becomes empty, the next one is found in a
  few instructions. The first version of this project walked over the empty levels, which took
  about 18 microseconds in a sparse book.
- **Orders come from a fixed pool** and are linked by index. Nothing is allocated while trading.
- **An order id contains its pool slot and a serial number.** The slot makes lookup one array
  access. The serial makes every id unique, so a late cancel cannot hit a newer order in the same
  slot.

### Queues between processes

One producer and one consumer, so no locks and no compare-and-swap. Each side has its index on
its own cache line, and keeps a copy of the other side's index so it seldom has to read it.

When a queue is full, someone has to be told. The gateway answers "busy" to the client. A shard
waits for the gateway to catch up, unless the gateway's heartbeat has stopped.

Commands that were waiting when an engine died were never accepted. The next engine refuses them
instead of running them late.

### Market data

The packet format follows Nasdaq's MoldUDP64: a session name, a sequence number and a count. UDP
loses packets, so a client needs three ways to repair its book:

- **Retransmit**, for a small gap.
- **Snapshot**, when it joins late or is far behind.
- **Heartbeat**, to notice that the very last message was lost.

The publisher answers these from its own copy of the books, so a slow client never slows down
matching. `BookBuilder` shares no code with the matching book. When their digests are equal, two
separate implementations agree.

### Measuring latency

`load_gen` sends at a fixed rate and counts from the moment each request was *due*. If it waited
for each answer before sending the next, a 10 ms stall would show up as one slow request, not as
all the requests that should have been sent in that time.

## What it does not do

- **Commands in flight during a crash are unknown to the client.** An order may be in the journal
  although its report was never sent. Real exchanges solve this by replaying each client's own
  report stream after logon. This one does not.
- **One machine.** There is no replica, so if the disk is lost, the journal is lost.
- **No journal snapshots.** Recovery replays from the beginning.
- **No authentication or encryption.** An account is just a number in the logon.
- **Only limit and market orders**, with GTC, IOC and FOK. No stop or iceberg orders, and no
  opening or closing auction.
- **Duplicate client order ids are not checked.**
- **Prices are limited to a fixed range** for each run.
