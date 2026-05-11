# Part 2: Pull Request Analysis

## Repository: aio-libs/aiokafka

### Selected PRs: #115 and #193

---

## PR #115 — Support for Compacted Topics (Skipped Offsets Fix)

**Link:** https://github.com/aio-libs/aiokafka/pull/115

### PR Summary

Kafka supports a feature called "log compaction," where a topic retains only the most recent message for each key, allowing older messages with the same key to be deleted. When this happens, offsets in the partition are no longer contiguous — some offset numbers are simply skipped. The consumer in aiokafka assumed a sequential, unbroken offset sequence. When it encountered a gap (a missing offset from a compacted topic), it would raise an error or enter a broken state — failing to read valid data that existed in the partition. This PR modifies the `fetcher.py` component to handle these gaps gracefully, allowing the consumer to continue reading from compacted topics without errors even when some offsets have been removed by Kafka's compaction process.

### Technical Changes

- **`aiokafka/fetcher.py`** — Modified offset validation and record iteration logic to tolerate non-contiguous offset sequences; the consumer no longer raises an error when the next fetched offset does not immediately follow the previous one

### Implementation Approach

Prior to this change, the fetcher maintained an expected next-offset value and compared each incoming record's offset to it strictly. In a compacted topic, records can arrive with offsets like 0, 1, 5, 9 (with 2, 3, 4, 6, 7, 8 having been compacted away). The old code would flag offset 5 as unexpected after reading offset 1.

The fix relaxes this constraint: instead of requiring the received offset to be exactly `expected_offset`, the code now accepts any offset that is greater than or equal to the last seen offset. This means the consumer treats the fetched record's offset as the new baseline rather than insisting on a strict sequential increment. The existing seek-and-fetch loop behavior remains intact; only the validation gate is loosened. Test coverage for this scenario slightly decreased (noted in the codecov report) since not all new branches were covered, but the maintainer accepted it for a 0.2.1 release.

### Potential Impact

The change affects any consumer reading from a Kafka topic with log compaction enabled. Previously such consumers would silently fail or crash; now they function correctly. The impact is limited to `fetcher.py` and does not affect the producer, coordinator, or connection layers. Any application relying on strictly sequential offset tracking as a data integrity check would need to be aware that gaps are now silently accepted.

---

## PR #193 — Added `seek_to_beginning` and `seek_to_end` API

**Link:** https://github.com/aio-libs/aiokafka/pull/193

### PR Summary

In the standard Java Kafka consumer client, developers can call `seekToBeginning()` or `seekToEnd()` on a consumer to reset its read position to the very first available message in a partition, or to skip ahead to the latest offset (i.e., only receive new messages going forward). The aiokafka Python consumer did not expose these convenience methods. Users who wanted this behavior had to manually look up the beginning or end offset and then call `seek()` with that value — a multi-step, error-prone workaround. This PR adds both `seek_to_beginning(*partitions)` and `seek_to_end(*partitions)` methods directly to the `AIOKafkaConsumer` class, bringing aiokafka's API to parity with the Java client and making it much more convenient for developers to control read position at the consumer level.

### Technical Changes

- **`aiokafka/consumer/consumer.py`** — Added `seek_to_beginning(*partitions)` and `seek_to_end(*partitions)` public methods to the `AIOKafkaConsumer` class
- **`aiokafka/consumer/subscription_state.py`** (likely) — Updated subscription/offset reset state to register the desired reset strategy (beginning or end) for the relevant partitions
- **Tests** — New integration test cases covering both methods with various partition inputs, including calling with no arguments (applies to all assigned partitions) and with specific `TopicPartition` objects

### Implementation Approach

The implementation follows the same pattern used internally by aiokafka's existing auto-offset-reset logic. When `seek_to_beginning` is called, the method marks the specified partitions (or all assigned partitions if none given) with an `EARLIEST` offset reset strategy in the subscription state. When `seek_to_end` is called, it marks them with a `LATEST` strategy. On the next fetch cycle, the fetcher detects these pending reset markers and issues an `OffsetFetch` request to the broker for those partitions to resolve the actual earliest/latest offset values. It then calls the underlying `seek()` method with the resolved offsets, clearing the reset marker. This lazy-resolution approach means the network call to get the actual offsets happens transparently in the background, and the user does not need to know the specific offset numbers.

### Potential Impact

Impacts the consumer public API surface. Existing code is unaffected since these are new additions. Applications that currently implement manual offset lookup + seek can be simplified. The subscription state and fetcher components are touched, so there is a risk of interaction with other offset management features (e.g., auto-commit, group rebalance), though the implementation follows established internal patterns that already handle these interactions.
