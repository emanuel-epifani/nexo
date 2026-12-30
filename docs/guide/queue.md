# Queue

**Durable FIFO buffer with acknowledgments.** Essential for load leveling and reliable background processing — video transcoding, email sending, order processing.

## Basic Usage

Provision the durable queue before deploying application workers:

::: code-group

```typescript
const result = await client.queue.create('emails');
console.log(result.status, result.definition.config);
```

```python
result = await client.queue.create("emails")
print(result.status, result.definition.config)
```

:::

Application code retrieves the existing queue and fails fast when provisioning is missing:

::: code-group

```typescript
const mailQueue = await client.queue.get<MailJob>('emails');
await mailQueue.push({ to: 'test@test.com' });
const subscription = await mailQueue.subscribe((message) => console.log(message));
await subscription.stop();
```

```python
mail_queue: NexoQueue[MailJob] = await client.queue.get("emails")
await mail_queue.push({"to": "test@test.com"})

async def handle_email(message: MailJob) -> None:
    print(message)

subscription = await mail_queue.subscribe(handle_email)
await subscription.stop()
```

:::

Delete the resource from an administrative process with `client.queue.delete("emails")`.

## Persistence

Queues are split over **four embedded SQLite databases** (WAL mode), because SQLite allows one writer at a time per file. The queue name decides the shard:

```
 orders    ──►  shard-0/queues.sqlite3  ◄── its own writer thread
 invoices  ──►  shard-1/queues.sqlite3  ◄── its own writer thread
 payments  ──►  shard-2/queues.sqlite3  ◄── ...
```

A busy queue therefore does not slow down queues on other shards, and several busy queues commit in parallel. One queue always lives in one shard, so its ordering and its guarantees do not depend on the others. Every command executes inside a SQLite transaction and replies are sent **only after the transaction commits**.

Each message gets a UUIDv7 when it enters the queue. Both SDKs expose it as 32 hexadecimal characters without hyphens. The ID stays the same across retries and DLQ replay. Its timestamp can reveal when the ID was generated. Delivery order follows priority and FIFO within each priority, so use the ID only to identify the message.

- **Durability**: with `synchronous = NORMAL`, a commit promises crash-consistency of the database file — a process crash never loses an acknowledged `push`, while an OS crash or power loss may lose the last unsynced commits. Consecutive commands are merged into bounded batches, amortizing transaction cost across the whole batch.
- **Backpressure**: storage commands pass through a bounded channel (count and bytes); when it fills, publishers wait for capacity instead of dropping messages.
- **Recovery**: on startup the engine reconciles durable state — in-flight leases are requeued or moved to the DLQ by `maxDeliveries` — without loading payloads into memory. Restart time is proportional to in-flight messages, not queue depth.
- **Fail-closed startup**: the persistence directory must contain only the shard directories, each with its database, WAL files and lock file. Foreign files — including databases written by previous versions — abort startup instead of being silently imported or ignored.

## Advanced Creation

Configure reliability and timeout settings:

::: code-group

```typescript
const result = await client.queue.create('critical-tasks', {
  // RELIABILITY
  visibilityTimeoutMs: 10000,  // Retry 10s after a consumer dies (default: 30s)
  maxDeliveries: 5,            // Move to DLQ after 5 failed deliveries (default: 5)
});
console.log(result.status, result.definition.config);
```

```python
result = await client.queue.create(
    "critical-tasks",
    visibility_timeout_ms=10000,  # Retry 10s after a consumer dies (default: 30s)
    max_deliveries=5,             # Move to DLQ after 5 failed deliveries (default: 5)
)
print(result.status, result.definition.config)
```

:::

`create()` returns `status: "created" | "unchanged"` plus the complete effective configuration. Repeating it with an equivalent configuration is safe; a different configuration raises `ResourceConfigurationConflictError`. Use `client.queue.describe(name)` to inspect the authoritative configuration without provisioning.

## Priority

::: code-group

```typescript
const criticalQueue = await client.queue.get<CriticalTask>('critical-tasks');

// PRIORITY: Higher value = delivered first (0-255)
await criticalQueue.push({ type: 'urgent' }, { priority: 255 });
```

```python
critical_queue: NexoQueue[CriticalTask] = await client.queue.get("critical-tasks")

# PRIORITY: Higher value = delivered first (0-255)
await critical_queue.push({"type": "urgent"}, priority=255)
```

:::

## Batch Push

Push multiple messages in a single network request. Reduces round-trip overhead and improves throughput when producing bursts of messages.

::: code-group

```typescript
await mailQ.pushBatch([
  { data: { to: 'user1@example.com' } },
  { data: { to: 'user2@example.com' } },
  { data: { to: 'user3@example.com' }, options: { priority: 10 } },
]);
```

```python
await mail_q.push_batch([
    {"data": {"to": "user1@example.com"}},
    {"data": {"to": "user2@example.com"}},
    {"data": {"to": "user3@example.com"}, "priority": 10},
])
```

:::

Each item can have its own `priority`. The server processes all items atomically under a single lock, then notifies consumers once.

## Consuming

`subscribe()` keeps your callback busy: as soon as one call finishes, the SDK asks the server for another message. When the queue is empty, the request waits on the server and is answered as soon as a message arrives.

```
 server                          consumer (concurrency = 3)

 ┌───┬───┬───┬───┬───┐            ┌──────────────────────┐
 │ 8 │ 7 │ 6 │ 5 │ 4 │            │ slot 1: message 1    │
 └───┴───┴───┴───┴───┘            │ slot 2: free ────────┼──► asks for 1 message, gets 4
   available to every consumer    │ slot 3: message 3    │
                                  └──────────────────────┘
```

A consumer holds only the messages it is working on. The others stay on the server, so another consumer can take them and an urgent message goes next.

### `concurrency` (default: 16)

How many callbacks run at the same time. It is the only option. Raise it when callbacks spend their time waiting on I/O (HTTP calls, database writes).

::: code-group

```typescript
await criticalQueue.subscribe(
  async (task) => { await processTask(task); },
  { concurrency: 50 },
);
```

```python
async def handle_task(task: CriticalTask) -> None:
    await process_task(task)

await critical_queue.subscribe(handle_task, concurrency=50)
```

:::

::: tip FIFO Ordering
Messages always *start* in order. With `concurrency` above 1 a later message can finish first: use `concurrency: 1` when the order of completion matters.
:::

### Slow callbacks

A callback can take as long as it needs, up to 30 minutes. While it runs, the SDK keeps telling the server that the message is still being worked on, so nobody else receives it.

| What happens | The message |
|:---|:---|
| The callback returns | is removed from the queue |
| The callback throws | is delivered again at once, or moves to the DLQ after `maxDeliveries` |
| The consumer crashes or loses the network | is delivered again after `visibilityTimeoutMs` |
| The callback is stuck for 30 minutes | is delivered again after `visibilityTimeoutMs`, and the SDK logs an error |

A stuck callback keeps its slot until it returns, because the SDK cannot kill it: set timeouts on the calls you make inside it.

::: warning CPU-bound callbacks
Synchronous code that blocks the process for longer than `visibilityTimeoutMs` also blocks the SDK, so the message is delivered again while you are still working on it. Move that work to a worker thread or process.
:::

`stop()` asks for no more messages and waits up to 5 seconds for the callbacks to finish, including those for messages the server was already sending. If one does not finish in time, `stop()` fails visibly.

Delivery is **at-least-once**: after a crash the same message can arrive twice, so make callbacks safe to repeat.

## Dead Letter Queue (DLQ)

Every queue automatically has a **dedicated DLQ**. When a message exceeds `maxDeliveries` (default: 5), it's moved to the DLQ automatically — no setup needed.

Since DLQs are created alongside their parent queue, you can inspect failed messages at any time via `queue.dlq`.

### Inspect Failed Messages

::: code-group

```typescript
const failedMessages = await criticalQueue.dlq.peek(10);
console.log(`Found ${failedMessages.total} failed messages`);

for (const msg of failedMessages.items) {
  console.log(`Message ${msg.id}: attempts=${msg.attempts}, reason=${msg.failureReason}`);
  console.log(`Payload:`, msg.data);
}
```

```python
failed_messages = await critical_queue.dlq.peek(10)
print(f"Found {failed_messages['total']} failed messages")

for msg in failed_messages["items"]:
    print(f"Message {msg['id']}: attempts={msg['attempts']}, reason={msg['failure_reason']}")
    print(f"Payload: {msg['data']}")
```

:::

### Replay or Discard

::: code-group

```typescript
// Replay: move back to main queue (resets attempts to 0)
const moved = await criticalQueue.dlq.replay(msg.id);

// Discard: permanently delete from DLQ
const deleted = await criticalQueue.dlq.delete(msg.id);

// Purge: clear all DLQ messages
const purgedCount = await criticalQueue.dlq.purge();
```

```python
# Replay: move back to main queue (resets attempts to 0)
moved = await critical_queue.dlq.replay(msg["id"])

# Discard: permanently delete from DLQ
deleted = await critical_queue.dlq.delete(msg["id"])

# Purge: clear all DLQ messages
purged_count = await critical_queue.dlq.purge()
```

:::

### API Reference

| Method | Description | Returns |
|:---|:---|:---|
| `peek(limit, offset)` | Inspect messages without removing them | `{ total, items[] }` |
| `moveToQueue(messageId)` | Replay message to main queue (resets attempts) | `boolean` |
| `delete(messageId)` | Permanently remove a single message | `boolean` |
| `purge()` | Remove all messages from DLQ | `number` (count) |

## Configuration

### How it works

1. Server starts → reads env vars (global defaults)
2. Queue created → server snapshots defaults into `config.json` (per-queue)
3. SDK can override `visibilityTimeoutMs` and `maxDeliveries` at creation — everything else uses system defaults
4. On restart → each queue reads its own `config.json` (ignores current env vars)

> **Existing queues are not affected by env var changes.** Only new queues pick up new defaults.

### Environment Variables

Global, set at server startup.

| Variable | Default | Description |
|:---|:---|:---|
| `QUEUE_ROOT_PERSISTENCE_PATH` | `./data/queues` | Directory containing the shards, one database and lock file each |
| `QUEUE_STORAGE_QUEUE_CAPACITY` | `16384` | Pending storage commands per shard before producers wait for capacity |
| `QUEUE_STORAGE_QUEUE_MAX_BYTES` | `268435456` (256MB) | Byte bound on queued command payloads, split evenly over the shards |
| `QUEUE_VISIBILITY_MS` | `30000` (30s) | Default visibility timeout — how long after a consumer dies its messages are redelivered |
| `QUEUE_MAX_DELIVERIES` | `5` | Default max delivery attempts before moving to DLQ |
| `QUEUE_DEFAULT_BATCH_SIZE` | `10` | Default batch size for server-side consume |
| `QUEUE_DEFAULT_WAIT_MS` | `0` | Default long-polling wait (ms) when queue is empty |

### SDK Overrides

Fields settable at `create()` time. If omitted, system defaults apply.

| Field | SDK option | System default (env var) |
|:---|:---|:---|
| Visibility timeout | `visibilityTimeoutMs` | `30000` (`QUEUE_VISIBILITY_MS`) |
| Max deliveries | `maxDeliveries` | `5` (`QUEUE_MAX_DELIVERIES`) |
