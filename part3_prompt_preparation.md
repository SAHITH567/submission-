# Part 3: Prompt Preparation

## Chosen PR: #193 — `seek_to_beginning` and `seek_to_end` API for AIOKafkaConsumer

**Repository:** https://github.com/aio-libs/aiokafka  
**PR:** https://github.com/aio-libs/aiokafka/pull/193

---

## 3.1.1 Repository Context

aiokafka is an open-source Python library that provides an asyncio-native client for Apache Kafka. Apache Kafka is a distributed messaging system where producers write messages to topics, and consumers read those messages from partitions of those topics. The challenge with using Kafka in Python async applications is that traditional Kafka client libraries are blocking — they halt the event loop while waiting for network responses. aiokafka solves this by re-implementing the Kafka client protocol using Python's asyncio, so all network I/O is non-blocking.

The library exposes two main classes: `AIOKafkaProducer` for sending messages, and `AIOKafkaConsumer` for reading messages. These classes are designed to feel familiar to developers who have used the synchronous `kafka-python` library, while integrating cleanly into async codebases using `async/await` syntax.

Intended users are Python backend developers building real-time data pipelines, microservices, event-driven architectures, or stream processing applications using frameworks like FastAPI, aiohttp, or Starlette. The library is well-suited to any scenario where high message throughput, low latency, and non-blocking I/O are required simultaneously.

The problem domain is distributed systems messaging — specifically the producer-consumer pattern over a partitioned, replicated log. Key concerns include partition assignment, consumer group coordination, offset tracking, and exactly-once or at-least-once delivery semantics. aiokafka addresses all of these in an asyncio-compatible manner.

---

## 3.1.2 Pull Request Description

PR #193 adds two new public methods to the `AIOKafkaConsumer` class: `seek_to_beginning(*partitions)` and `seek_to_end(*partitions)`.

**Previous behavior:** If a developer wanted to reset a consumer to the earliest available message in a partition (for example, to replay all historical data), or skip forward to the latest offset (to ignore old messages and only process new ones going forward), they had to do this manually. They would need to call `consumer.beginning_offsets(partitions)` or `consumer.end_offsets(partitions)` to get the actual offset number, and then call `consumer.seek(partition, offset)` for each partition. This was verbose, error-prone, and inconsistent with the Java Kafka client API.

**New behavior:** Developers can now call `consumer.seek_to_beginning()` to rewind all assigned partitions to the beginning, or `consumer.seek_to_beginning(tp1, tp2)` to target specific `TopicPartition` objects. Similarly, `consumer.seek_to_end()` or `consumer.seek_to_end(tp1)` moves the read position to the latest offset. The actual offset value is resolved lazily on the next fetch cycle by sending an `OffsetFetch` request to the broker, so the caller does not need to manage offset numbers directly.

These changes are needed because they bring aiokafka's consumer API to parity with the official Java Kafka client, reduce boilerplate in application code, and handle the partition-targeting logic correctly inside the library where it belongs.

---

## 3.1.3 Acceptance Criteria

✓ When `consumer.seek_to_beginning()` is called with no arguments, all currently assigned partitions should have their read position reset to the earliest available offset the next time the consumer fetches messages.

✓ When `consumer.seek_to_beginning(tp1, tp2)` is called with specific `TopicPartition` objects, only those partitions should be reset; other assigned partitions should continue from their current offset unaffected.

✓ When `consumer.seek_to_end()` is called, all assigned partitions should advance their read position to the latest offset, so that the consumer only receives messages produced after the call.

✓ When `consumer.seek_to_end(tp)` is called with a `TopicPartition` that is not in the consumer's current assignment, the implementation should raise a `ValueError` with a clear message (consistent with how `seek()` handles invalid partitions).

✓ The implementation should handle the case where `seek_to_beginning` or `seek_to_end` is called before the consumer has started (`await consumer.start()`), and should raise an appropriate error rather than silently failing.

✓ After calling `seek_to_beginning`, subsequent calls to `consumer.position(tp)` should reflect the beginning offset once the fetch cycle has resolved it.

✓ The methods should be compatible with consumer group usage — calling `seek_to_beginning` inside a group should not conflict with the group coordinator's offset management.

---

## 3.1.4 Edge Cases

**1. Calling with no arguments on a consumer with no assigned partitions:**  
If the consumer has not yet been assigned any partitions (e.g., called before `start()` or before a group rebalance has completed), `seek_to_beginning()` or `seek_to_end()` with no arguments should either raise a meaningful error or be a no-op with a documented behavior. Silently succeeding here would be deceptive since there is nothing to seek.

**2. Calling with a mix of valid and invalid TopicPartition objects:**  
If the caller passes `tp1` (assigned) and `tp2` (not assigned) together, the method should raise a `ValueError` for `tp2` before applying any changes, rather than partially seeking `tp1` and then failing — which would leave the consumer in an inconsistent intermediate state.

**3. Race condition with group rebalance:**  
If a partition rebalance occurs between the call to `seek_to_beginning` and the next fetch cycle (when the offset is actually resolved), the partition may be reassigned away from this consumer. The implementation should gracefully handle the case where a pending "seek to beginning" marker is set for a partition that is no longer assigned after the rebalance, without raising an error or interfering with the new assignment.

**4. Interaction with `auto_offset_reset` configuration:**  
If the consumer is configured with `auto_offset_reset="earliest"` or `"latest"`, calling `seek_to_beginning` or `seek_to_end` explicitly should take precedence over the automatic reset behavior and should not be overridden by internal reset logic.

---

## 3.1.5 Initial Prompt

```
You are implementing a feature for the `aiokafka` Python library — an asyncio-native Apache Kafka client.

## Repository Context
The repository is at https://github.com/aio-libs/aiokafka. It provides `AIOKafkaConsumer` and `AIOKafkaProducer` classes. The consumer handles Kafka partition assignment, offset tracking, group coordination, and message fetching — all using Python's asyncio. The main consumer class is in `aiokafka/consumer/consumer.py`. Offset/partition state is managed via a `SubscriptionState` object in `aiokafka/consumer/subscription_state.py`. The fetcher (which does actual network I/O) is in `aiokafka/fetcher.py`.

## Task
Implement PR #193: Add `seek_to_beginning(*partitions)` and `seek_to_end(*partitions)` public methods to `AIOKafkaConsumer`.

## What These Methods Should Do
- `seek_to_beginning(*partitions)`: Resets the fetch position for the given partitions (or all assigned partitions if none specified) to the earliest available offset. The actual offset value is resolved lazily — on the next fetch cycle, the fetcher should detect a pending EARLIEST reset marker and query the broker for the real offset, then call `seek()` internally.
- `seek_to_end(*partitions)`: Same as above, but resets to the LATEST offset. The consumer will only receive messages produced after this call for the affected partitions.

## Implementation Requirements
1. Add both methods to `AIOKafkaConsumer` in `aiokafka/consumer/consumer.py`.
2. Each method accepts zero or more `TopicPartition` objects as positional arguments.
3. If no arguments are provided, apply to all currently assigned partitions.
4. Use the existing internal offset reset strategy mechanism (EARLIEST/LATEST) already present in `SubscriptionState` to register the reset, so the fetcher picks it up on the next poll.
5. Raise `ValueError` if any specified `TopicPartition` is not in the consumer's current assignment.
6. Raise an appropriate error if called before `consumer.start()`.

## Acceptance Criteria to Satisfy
- `seek_to_beginning()` with no args resets all assigned partitions to earliest.
- `seek_to_beginning(tp1, tp2)` resets only those specific partitions.
- `seek_to_end()` advances all partitions to latest.
- Invalid/unassigned TopicPartition raises `ValueError`.
- Consumer position reflects new offset after the next fetch resolves it.
- Compatible with group consumer usage.

## Edge Cases to Handle
- No assigned partitions when called with no args — raise or document clearly.
- Mix of valid and invalid partitions — raise before applying any changes.
- Rebalance occurs between seek call and fetch resolution — handle gracefully (no crash).
- Interaction with `auto_offset_reset` config — explicit seek takes precedence.

## Testing Requirements
Write integration tests (following the existing pattern in `tests/test_consumer.py`) that:
1. Verify `seek_to_beginning()` causes the consumer to re-read messages from the first offset.
2. Verify `seek_to_end()` causes the consumer to skip existing messages and only receive new ones.
3. Verify correct `ValueError` when passing an unassigned partition.
4. Verify behavior in a group consumer context (multiple consumers sharing a topic).

Follow the coding style of the existing codebase: use async/await syntax, use `asyncio` directly, and keep method docstrings consistent with the existing `seek()` method's documentation format.
```
