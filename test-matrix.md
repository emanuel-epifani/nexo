# Test Matrix

Every externally visible behavior has a unique scenario ID, declared here exactly once.

**Workflow**: before implementing a behavior test, declare its row in the active section
(`## SDK E2E` or `## Rust Integration`) — `node scripts/check-test-parity.mjs` then reports
it as missing until the implementation exists. Rows under `## Planned` are the backlog:
valid ideas with no implementations yet, checked for syntax and uniqueness only. Run the
parity check and the real test suites separately; this file carries no status columns.

Each implementation carries its scenario tag on the line directly above the test
declaration: `// @scenario <id>` in Rust and TypeScript, `# @scenario <id>` in Python.

## Planned

## SDK E2E

Each active row must have exactly one TypeScript and one Python E2E test.

### Store

- `store_basic_crud` - Reading back a written value and deleting it must leave no stale key.
- `store_ttl_expiration` - A key written with a TTL must be gone after the deadline.
- `store_ttl_zero_rejected` - A zero TTL must be rejected instead of deleting the key.
- `store_invalid_ttl_preserves_value` - A rejected TTL overwrite must leave the previously stored value untouched.
- `store_no_ttl_persistent` - A key written without TTL must survive arbitrary time.
- `store_get_nonexistent` - Getting a missing key must return null, not an error.
- `store_del_nonexistent` - Deleting a missing key must succeed idempotently.
- `store_overwrite` - Rewriting a key must replace the old value completely.
- `store_large_value` - A 1MB value must round-trip intact.
- `store_incr_new_key` - Incrementing a missing key must start from zero.
- `store_incr_existing` - Incrementing an existing integer must add the delta.
- `store_incr_negative` - A negative delta must decrement the stored integer.
- `store_incr_non_integer` - Incrementing a non-integer value must fail.
- `store_incr_preserves_ttl` - Incrementing a counter must not turn expiring data into permanent state.
- `store_incr_negative_new` - A negative delta on a missing key must start negative from zero.
- `store_incr_get_returns_int` - Reading a key after incr must return a number, not a string.
- `store_clear_all` - Clearing without a prefix must remove every key and report the count.
- `store_clear_prefix` - Clearing with a prefix must remove only matching keys and report the count.
- `store_clear_prefix_no_match` - Clearing with a prefix that matches nothing must report zero.

### PubSub

- `pubsub_exact_match` - Publishing on a concrete topic must reach only its subscribers.
- `pubsub_wildcard_plus` - A `+` subscription must match exactly one topic segment.
- `pubsub_wildcard_hash` - A `#` subscription must match any number of trailing segments.
- `pubsub_clear_retained` - Publishing an empty retained payload must clear the retained message.
- `pubsub_clear_no_spurious_delivery` - Clearing a retained message must not deliver a spurious empty message to live subscribers.
- `pubsub_reject_invalid_ttl` - Invalid retained TTL values must be rejected.
- `pubsub_async_callbacks` - Async subscriber callbacks must be awaited correctly.
- `pubsub_slow_callback_no_block` - A slow callback must not block unrelated broker operations.
- `pubsub_parallel_subscriptions` - Subscriptions on different topics must progress independently.
- `pubsub_same_pattern_local` - Two local listeners on one wildcard pattern must share the wire subscription and stop independently.
- `pubsub_local_overflow` - A bounded slow local listener must be stopped without unbounded memory growth.
- `pubsub_retained_new_subscriber` - A retained message must be delivered to a subscriber that joins later.
- `pubsub_retained_overwrite` - A second retained publish must replace the first.
- `pubsub_retained_ttl_expiry` - A retained message must not be delivered after its TTL expires.
- `pubsub_subscription_stop` - Stopping a subscription must end its deliveries.
- `pubsub_combined_wildcards` - Combined wildcards `a/+/b/#` must match correctly.
- `pubsub_broadcast_3plus` - One publish must fan out to three or more subscribers on the same topic.
- `pubsub_disconnect_cleanup` - Disconnecting one subscriber must not break the topic for the others.
- `pubsub_retained_wildcard_plus` - Retained messages must be delivered to a matching `+` subscriber.
- `pubsub_retained_wildcard_hash` - Retained messages must be delivered to a matching `#` subscriber.
- `pubsub_slow_consumer_disconnect` - A slow consumer disconnected by the server must not affect other subscribers.
- `pubsub_retained_replay_once_per_subscription` - Overlapping subscriptions must each receive the retained value exactly once.
- `pubsub_callback_awaits_own_stop` - A callback must be able to await the stop of its own subscription without deadlocking.
- `pubsub_disconnect_closes_subscriptions` - Explicit client disconnect must close every active subscription.
- `pubsub_stop_while_disconnected` - Stopping the final listener while the socket is down must resolve cleanly without throwing.

### Queue

- `queue_full_lifecycle` - Create, push, subscribe, consume and ack must complete end to end.
- `queue_priority` - A higher priority message must be consumed before a lower one.
- `queue_push_batch` - Every message of a pushed batch must be consumable with distinct UUIDv7 IDs.
- `queue_push_batch_mixed_priority` - A batch with mixed priorities must be consumed in priority order.
- `queue_push_batch_empty` - An empty pushBatch must be handled gracefully.
- `queue_nack_dlq` - An explicit NACK must persist its failure reason in the DLQ.
- `queue_retry_dlq` - A message exceeding max deliveries must land in the DLQ.
- `queue_dlq_workflow` - The DLQ must support peek, replay, delete and purge end to end.
- `queue_concurrency_serial` - concurrency=1 must serialize callback execution.
- `queue_concurrency_parallel` - concurrency>1 must process messages in parallel.
- `queue_multiple_subscribers` - Multiple parallel subscribers on one queue must scale in-process consumption.
- `queue_no_dlq_on_shutdown` - A graceful shutdown must requeue in-flight messages instead of DLQing them.
- `queue_stop_on_delete` - A consumer must stop when its queue is deleted mid-subscription.
- `queue_subscribe_missing` - Subscribing to a missing queue must fail fast before starting any loop.
- `queue_reject_batch_size_zero` - batchSize=0 in subscribe must be rejected.
- `queue_reject_concurrency_zero` - concurrency=0 in subscribe must be rejected.
- `queue_exists` - exists() must return true after create and false before.
- `queue_create_idempotent` - Creating the same queue twice with equal config must report created then unchanged.
- `queue_config_conflict_typed` - Recreating with drifted config must raise the typed conflict error with details.
- `queue_get_missing` - Fail-fast get on an absent queue must raise the typed not-found error.
- `queue_exists_transport_error` - exists must propagate connection errors instead of returning false.
- `queue_empty_no_wait` - Consuming an empty queue without waiting must return immediately.
- `queue_partial_batch` - A consume must return a partial batch when fewer messages than batchSize exist.
- `queue_long_poll_wakeup` - A long-polling consumer must wake as soon as a message is pushed.
- `queue_fifo_same_priority` - FIFO ordering must hold within one priority level.
- `queue_push_deleted_fails` - Pushing to a deleted queue must fail.
- `queue_subscribe_payload` - Subscribers receive the original payload through the callback.
- `queue_redelivery_after_callback_failure` - A callback failure must cause redelivery to the same live subscription.
- `queue_stop_cancels_long_poll` - stop() must return quickly even while long-polling an empty queue.

### Stream

- `stream_happy_path` - Create, publish and group consumption must deliver the message end to end.
- `stream_subscribe_nonexistent` - Subscribing to a missing stream must fail fast.
- `stream_independent_groups` - Independent groups must each receive every message.
- `stream_same_group_distribution` - Consumers in one group must split messages without duplicates.
- `stream_consumer_disconnect` - A consumer disconnecting mid-stream must not lose data.
- `stream_history_sync` - A new group must replay history from the beginning.
- `stream_stop_quickly` - stop() must not wait out the long-poll timeout.
- `stream_stop_during_callback` - Stop must wait for started callbacks and their acks before leaving the group.
- `stream_stop_callback_timeout` - Stop must fail visibly when a callback exceeds its grace period instead of hanging.
- `stream_stop_ack_failure` - A batch update failure during stop must surface to the caller.
- `stream_active_ack_failure` - A batch update failure while active must trigger rejoin and redelivery.
- `stream_ordering_concurrency_1` - concurrency=1 must serialize callback execution.
- `stream_parallel_concurrency` - concurrency>1 must process messages in parallel.
- `stream_incremental_ack` - A fast callback must ack and free its key without waiting for a slow callback in the same batch.
- `stream_seek` - Seeking to beginning and end must reposition group consumption.
- `stream_stop_during_long_poll` - Stop during an idle long-poll must return quickly.
- `stream_no_delivery_after_stop` - No message may be delivered after stop() returns.
- `stream_publish_batch_seq` - Batch publish must return the assigned sequence numbers.
- `stream_publish_batch_keys` - Batch publish must preserve per-item keys.
- `stream_publish_string_key` - A string key must round-trip to the consumer.
- `stream_publish_bytes_key` - A binary key must round-trip to the consumer.
- `stream_publish_bytes_data` - Binary payloads must arrive as raw bytes.
- `stream_publish_arraybuffer_data` - ArrayBuffer/memoryview payloads must arrive as raw bytes.
- `stream_publish_batch_empty` - An empty publish batch must be handled gracefully.
- `stream_empty_key_rejected` - Empty keys must be rejected instead of silently becoming keyless.
- `stream_publish_batch_limit` - Publish batches above the protocol limit must be rejected locally.
- `stream_exists` - exists() must return true after create and false before.
- `stream_create_idempotent` - Creating the same stream twice with equal config must report created then unchanged.
- `stream_config_conflict_typed` - Recreating with drifted config must raise the typed conflict error with details.
- `stream_get_missing` - Fail-fast get on an absent stream must raise the typed not-found error.
- `stream_exists_transport_error` - exists must propagate connection errors instead of returning false.
- `stream_invalid_name` - Stream names that escape the persistence directory must be rejected.
- `stream_invalid_runtime_options` - Invalid seek targets and zero polling options must be rejected.
- `stream_invalid_executor_options` - Out-of-range executor options must be rejected before any JOIN.
- `stream_ops_after_delete_fail` - Operations on a deleted stream must fail.
- `stream_peek_dls_empty` - Peeking an empty DLS must return an empty array.
- `stream_purge_dls_empty` - Purging an empty DLS must return zero.
- `stream_resubscribe_after_stop` - Resubscribing a group after stop must deliver only new messages.
- `stream_multi_groups_simultaneous` - Multiple independent groups must receive all messages simultaneously.
- `stream_per_key_ordering` - Same-key callbacks must run one at a time while different keys run in parallel.
- `stream_same_key_sequential` - Same-key messages in one batch must be processed strictly sequentially.
- `stream_mid_batch_failure_prefix` - A mid-batch callback failure must never replay the confirmed prefix; the suffix resumes after ack-wait.
- `stream_same_key_exclusivity` - One key must never be leased to two consumers at once.
- `stream_stop_mid_batch` - Stop mid-batch must confirm only the processed prefix and redeliver the tail on resubscribe.
- `stream_continuous_refill` - Independent keys must keep refilling while one batch's callback is held.
- `stream_blocked_prefix_refill` - A second member must consume a new independent key behind a blocked prefix, then the group must resume that prefix in order.
- `stream_callback_timeout` - A timed-out callback must be cancelled while other keys keep running.
- `stream_key_gate_survives_seek` - A key execution gate must survive a seek so an old uncooperative callback still blocks the regranted key.

### Connection

- `conn_request_timeout` - A long poll exceeding the client deadline must raise a timeout without closing the session.
- `conn_fire_and_forget_disconnected` - A fire-and-forget invoke on a dead connection must be dropped silently without notifying handlers.
- `conn_reject_pending_on_disconnect` - Pending requests must reject when the connection drops.
- `conn_signal_listeners` - SIGINT/SIGTERM listeners must be registered on connect and removed on disconnect.
- `conn_multiple_clients_listeners` - Multiple clients must register their signal listeners independently.

### Reconnection

- `conn_pubsub_auto_resubscribe` - Subscriptions must be restored after a reconnect.
- `conn_queue_resume_consume` - A queue consumer loop must resume after a reconnect.
- `conn_stream_rejoin_group` - A stream consumer must rejoin its group after a reconnect.
- `conn_queue_inflight_redelivered` - An in-flight queue message must be redelivered after a crash (at-least-once).
- `conn_queue_push_during_disconnect` - push() during a disconnect must fail with a predictable error.
- `conn_queue_double_crash` - Surviving a double crash must not duplicate consumer loops.
- `conn_queue_stop_during_disconnect` - stop() during a disconnect must prevent the loop from resuming.
- `conn_pubsub_topics_before_after_crash` - Topics subscribed before and after a crash must all receive messages.
- `conn_stream_inflight_redelivered` - An in-flight stream message must be redelivered after a crash.
- `conn_stream_same_key_serial` - Same-key messages must be delivered serially over TCP.

### Cross-Broker

- `cross_store_binary` - Raw binary payloads must round-trip through the store.
- `cross_queue_binary` - Raw binary payloads must round-trip through the queue.
- `cross_pubsub_binary` - Raw binary payloads must round-trip through pub-sub.
- `cross_stream_binary` - Raw binary payloads must round-trip through the stream.
- `cross_json_special_chars` - JSON serialization must survive special characters and nested objects.
- `cross_empty_string_vs_null` - Empty string and null must stay distinguishable across the wire.

## Rust Integration

Each active row must have exactly one Rust integration test.

### Store

- `rust_store_basic_crud` - Reading back a written value and deleting it must leave no stale key.
- `rust_store_overwrite_value` - Rewriting a key must replace the old value completely.
- `rust_store_no_ttl_is_persistent` - A key written without TTL must survive arbitrary time.
- `rust_store_ttl_expiration` - A key written with a TTL must be gone after the deadline.
- `rust_store_ttl_zero_is_error` - A zero TTL must be rejected instead of deleting the key.
- `rust_store_invalid_ttl_preserves_value` - A rejected TTL overwrite must leave the previously stored value untouched.
- `rust_store_incr_new_key_starts_from_zero` - Incrementing a missing key must start from zero.
- `rust_store_incr_existing_integer` - Incrementing an existing integer must add the delta.
- `rust_store_incr_negative_delta` - A negative delta must decrement the stored integer.
- `rust_store_incr_non_integer_value_errors` - Incrementing a non-integer value must fail.
- `rust_store_incr_overflow_errors` - Incrementing past the integer ceiling must fail rather than wrap.
- `rust_store_incr_preserves_ttl` - Incrementing a counter must not turn expiring data into permanent state.
- `rust_store_incr_on_expired_key_starts_from_zero` - Incrementing an expired key must restart from zero.
- `rust_store_incr_negative_on_new_key` - A negative delta on a missing key must start negative from zero.
- `rust_store_clear_all_removes_everything` - Clearing without a prefix must remove every key and report the count.
- `rust_store_clear_all_on_empty_returns_zero` - Clearing an empty store must report zero.
- `rust_store_clear_with_prefix_removes_only_matching` - Clearing with a prefix must remove only matching keys.
- `rust_store_clear_with_prefix_no_match_returns_zero` - Clearing with a non-matching prefix must report zero and keep all keys.
- `rust_store_clear_with_prefix_empty_string_clears_all` - An empty prefix must behave like a full clear.

### PubSub

- `rust_pubsub_basic_pub_sub` - Publishing on a concrete topic must reach exactly its subscribers.
- `rust_pubsub_wildcard_plus_single_level` - A `+` subscription must match exactly one topic segment.
- `rust_pubsub_wildcard_hash_multi_level` - A `#` subscription must match any number of trailing segments.
- `rust_pubsub_global_hash_subscriber` - A bare `#` subscription must receive publishes on every topic.
- `rust_pubsub_multiple_clients_same_topic` - One publish must fan out to multiple clients on the same topic.
- `rust_pubsub_multiple_wildcards_same_message` - A message must reach every matching wildcard subscription without cross-talk.
- `rust_pubsub_retained_messages` - A retained message must be delivered to a subscriber that joins later.
- `rust_pubsub_retained_with_custom_ttl` - A retained message must survive until its custom TTL expires.
- `rust_pubsub_clear_retained_with_empty_payload` - Publishing an empty retained payload must clear the retained message.
- `rust_pubsub_retained_with_wildcard_subscribe` - Retained messages must be delivered to matching wildcard subscribers.
- `rust_pubsub_retained_overwrite_same_topic` - A second retained publish must replace the first.
- `rust_pubsub_concurrent_subscribe_and_publish_retained` - A retained publish racing a subscribe must still be replayed exactly once.
- `rust_pubsub_clear_retained_does_not_deliver_to_current_subscribers` - Clearing a retained message must not deliver a spurious empty message to live subscribers.
- `rust_pubsub_duplicate_sub_must_not_replay_retained_twice` - Re-subscribing an already subscribed pattern must not replay the retained message twice.
- `rust_pubsub_retained_replay_must_not_disconnect_a_runnable_consumer_on_burst_size` - A retained replay burst must not trip the slow-consumer disconnect of a healthy subscriber.
- `rust_pubsub_retained_persistence_across_restart` - Retained messages must survive a manager restart.
- `rust_pubsub_retained_update_and_clear_persist_across_restart` - Retained updates and clears must survive a manager restart.
- `rust_pubsub_expired_retained_not_loaded_after_restart` - Expired retained messages must not be loaded after a restart.
- `rust_pubsub_cleanup_expired_retained_background` - The background sweeper must remove expired retained messages.
- `rust_pubsub_shutdown_flushes_retained_messages` - Shutdown must flush pending retained messages to disk.
- `rust_pubsub_shutdown_must_stop_old_tasks_from_overwriting_a_new_manager` - A shutdown manager's tasks must never overwrite the state of a restarted one.
- `rust_pubsub_failed_flush_must_be_retried_without_another_publish` - A failed retained flush must be retried without requiring another publish.
- `rust_pubsub_malformed_retained_store_must_fail_startup_not_start_empty` - A corrupted retained store must fail startup loudly instead of starting empty.
- `rust_pubsub_cleanup_on_disconnect` - Disconnecting a client must remove its subscriptions without breaking the topic.
- `rust_pubsub_same_client_multiple_subscriptions` - One client must be able to hold multiple independent subscriptions.
- `rust_pubsub_unsubscribe_without_subscribe` - Unsubscribing a pattern never subscribed must be a no-op.
- `rust_pubsub_disconnect_during_subscribe` - A disconnect racing a subscribe must not leave a dangling subscription.
- `rust_pubsub_unsubscribe_invalid_pattern_does_not_remove_valid_subscription` - An invalid unsubscribe pattern must not remove the valid subscription.
- `rust_pubsub_unsubscribe_never_subscribed_is_noop` - Unsubscribing a pattern the client never subscribed must be a silent no-op.
- `rust_pubsub_subscribe_hash_in_middle_rejected` - A `#` in a non-terminal segment must be rejected.
- `rust_pubsub_subscribe_hash_at_end_ok` - A trailing `#` must be accepted.
- `rust_pubsub_subscribe_empty_pattern_rejected` - An empty subscription pattern must be rejected.
- `rust_pubsub_subscribe_empty_segment_rejected` - A pattern with an empty segment must be rejected.
- `rust_pubsub_subscribe_plus_anywhere_ok` - A `+` wildcard must be accepted in any segment.
- `rust_pubsub_publish_with_plus_rejected` - Publishing to a topic containing `+` must be rejected.
- `rust_pubsub_publish_with_hash_rejected` - Publishing to a topic containing `#` must be rejected.
- `rust_pubsub_publish_empty_topic_rejected` - Publishing to an empty topic must be rejected.
- `rust_pubsub_publish_empty_segment_rejected` - Publishing to a topic with an empty segment must be rejected.
- `rust_pubsub_publish_concrete_topic_ok` - Publishing to a concrete topic must be accepted.
- `rust_pubsub_subscribe_invalid_pattern_no_delivery` - A rejected subscription pattern must never receive deliveries.
- `rust_pubsub_publish_with_wildcard_no_delivery` - A rejected wildcard publish must never be delivered.
- `rust_pubsub_concurrent_publish_disconnect` - A disconnect racing an active publish stream must not corrupt the topic.
- `rust_pubsub_concurrent_disconnect_and_publish` - Publish and disconnect interleavings must leave consistent subscription state.
- `rust_pubsub_slow_subscriber_gets_disconnected` - A subscriber that stops draining must be disconnected by the server.
- `rust_pubsub_slow_subscriber_subscription_removed_from_tree` - A disconnected slow subscriber must be removed from the routing tree.
- `rust_pubsub_slow_subscriber_does_not_block_others` - One slow subscriber must not stall delivery to the others.

### Queue

- `rust_queue_basic_push_pop_ack` - Push, consume and ack must complete end to end.
- `rust_queue_consume_batch_rejects_zero` - A zero batch size must be rejected.
- `rust_queue_provisioning_result_describe_and_conflict` - Create must report created then unchanged, and drifted config must conflict.
- `rust_queue_delete_queue` - Deleting a queue must remove it and its state.
- `rust_queue_fifo_ordering` - Same-priority messages must be delivered in FIFO order.
- `rust_queue_priority_ordering` - Higher priority messages must be delivered before lower ones.
- `rust_queue_priority_than_fifo_ordering` - Priority must dominate FIFO across interleaved pushes.
- `rust_queue_retry_and_dlq` - A message exceeding max deliveries must land in the DLQ with its failure history.
- `rust_queue_dlq_delete_and_purge` - The DLQ must support deleting single entries and purging all.
- `rust_queue_dlq_persistence_after_restart` - DLQ contents must survive a manager restart.
- `rust_queue_failure_reason_survives_restart` - The recorded failure reason must survive a restart.
- `rust_queue_dlq_seq_persists_and_peek_order` - DLQ sequence ordering must persist and peek must reflect it.
- `rust_queue_batch_consume` - A batch consume must return up to batchSize messages in one response.
- `rust_queue_batch_push_single_item` - A single-item batch push must behave like a plain push.
- `rust_queue_batch_push_multiple_items` - A multi-item batch push must enqueue every item.
- `rust_queue_batch_push_mixed_priorities` - A batch with mixed priorities must be dequeued in priority order.
- `rust_queue_batch_push_empty` - An empty batch push must be handled gracefully.
- `rust_queue_batch_push_nonexistent_queue` - Batch pushing to a missing queue must fail.
- `rust_queue_long_polling` - A long-poll consume must wake as soon as a message is pushed.
- `rust_queue_long_polling_timeout` - A long-poll consume on an empty queue must return empty after its timeout.
- `rust_queue_long_polling_uses_earliest_waiter_expiration` - Concurrent waiters must be bounded by the earliest expiration.
- `rust_queue_long_polling_dispatch_both_waiters_get_messages` - Enough messages must satisfy every waiting long-poll consumer.
- `rust_queue_crash_recovery_messages` - Unacked messages must survive a crash and be consumable after recovery.
- `rust_queue_fifo_order_survives_restart` - FIFO ordering must survive a restart.
- `rust_queue_acked_persistence` - Acked messages must never reappear after a restart.
- `rust_queue_inflight_recovery_timeout` - In-flight messages must be requeued after their visibility timeout post-recovery.
- `rust_queue_warm_start_auto_restore` - A warm start must restore existing queues without manual re-creation.
- `rust_queue_corrupted_db_prevents_queue_registration` - A corrupted database must prevent the queue from registering instead of starting empty.
- `rust_queue_ready_seq_persists_for_new_pushes` - The ready sequence must persist so post-restart pushes keep ordering.
- `rust_queue_ready_seq_order_with_timeout_requeue_after_restart` - Ready ordering must hold across timeout requeues after a restart.
- `rust_queue_shutdown_flushes_pending_messages` - Shutdown must flush pending messages to disk.
- `rust_queue_create_rejects_path_traversal_names` - Names escaping the persistence directory must be rejected on create.
- `rust_queue_delete_rejects_path_traversal_names` - Names escaping the persistence directory must be rejected on delete.
- `rust_queue_exists_returns_false_for_invalid_names` - exists must report false for invalid names instead of erroring.
- `rust_queue_create_rejects_empty_name` - An empty queue name must be rejected.
- `rust_queue_create_rejects_name_with_spaces` - Names containing spaces must be rejected.
- `rust_queue_ack_with_valid_token_succeeds` - An ack carrying the current delivery token must succeed.
- `rust_queue_ack_with_stale_token_returns_false` - An ack carrying a stale token must be refused.
- `rust_queue_nack_with_stale_token_returns_false` - A nack carrying a stale token must be refused.
- `rust_queue_token_changes_on_requeue` - A requeue must mint a fresh delivery token.
- `rust_queue_ack_with_zero_token_on_inflight_is_stale` - A zero token must never match an in-flight delivery.
- `rust_queue_ack_with_old_token_after_timeout_fails_before_repop` - An ack with a pre-timeout token must fail even before the message is re-popped.
- `rust_queue_nack_with_old_token_after_timeout_fails_before_repop` - A nack with a pre-timeout token must fail even before the message is re-popped.
- `rust_queue_ack_after_expired_lease_fails` - An ack arriving after the lease expired must be refused.

### Stream

- `rust_stream_basic_flow` - Publish, join and fetch must deliver the message end to end.
- `rust_stream_provisioning_result_describe_and_conflict` - Create must report created then unchanged, and drifted config must conflict.
- `rust_stream_delete_stream` - Deleting a stream must remove it and its state.
- `rust_stream_concurrent_delete_and_publish_cannot_resurrect_stream` - A publish racing a delete must never resurrect the stream.
- `rust_stream_ordering` - Sequence numbers must increase monotonically in publication order.
- `rust_stream_timeout_redelivery_and_max_deliveries_park` - Unacked messages must be redelivered after timeout and parked once max deliveries is hit.
- `rust_stream_ack_floor_advancement` - The ack floor must advance exactly over contiguously acked sequences.
- `rust_stream_max_ack_pending_backpressure` - Delivery must pause when the group's max ack pending is saturated.
- `rust_stream_read_beyond_high_watermark` - Reading beyond the high watermark must return empty rather than error or invent data.
- `rust_stream_batched_delivery_integrity_across_concurrent_groups` - Batched delivery must preserve per-group integrity under concurrent consumption.
- `rust_stream_concurrent_reads_different_streams` - Concurrent reads on different streams must not interfere.
- `rust_stream_high_pending_fetch_and_mass_ack` - Mass acking a high pending backlog must settle every sequence exactly once.
- `rust_stream_high_pending_out_of_order_ack` - Out-of-order acks over a high pending backlog must still advance the floor correctly.
- `rust_stream_mass_redelivery_after_timeout` - A mass timeout must redeliver the whole backlog without loss or duplication.
- `rust_stream_fetch_partial_batch_does_not_block_next_deliver` - A partially consumed fetch batch must not block subsequent deliveries.
- `rust_stream_long_poll_fetch_wakes_on_publish` - A pending long-poll fetch must wake as soon as a message is published.
- `rust_stream_long_poll_fetch_times_out` - A long-poll fetch on an idle stream must return empty after its timeout.
- `rust_stream_ack_wakes_backpressured_long_poll` - An ack freeing capacity must wake backpressured long-polling consumers.
- `rust_stream_publish_during_fetch_interleaving` - A publish landing mid long-poll must be delivered to the waiting consumer.
- `rust_stream_leave_cancels_inflight_fetch` - Leaving a group must cancel its in-flight fetch immediately.
- `rust_stream_multi_consumer_parallel_fetch` - Multiple consumers in one group must fetch in parallel without duplicate leases.
- `rust_stream_disconnect_redelivers_inflight_to_another_consumer` - A disconnecting consumer's in-flight messages must be redelivered to another member.
- `rust_stream_stale_receipt_ack_is_fenced` - An ack carrying a stale receipt must be fenced off.
- `rust_stream_fetch_without_join` - Fetching without joining the group must be rejected.
- `rust_stream_epoch_fencing_old_epoch_rejected` - Requests carrying an old epoch must be rejected after rejoin.
- `rust_stream_multi_consumer_stress` - Many consumers churning join/leave under load must keep delivery consistent.
- `rust_stream_disconnect_redelivery_stress` - Repeated disconnects under load must redeliver in-flight work without loss.
- `rust_stream_write_and_recover` - Published events must be readable after a restart.
- `rust_stream_ack_floor_persistence` - The group ack floor must survive a restart.
- `rust_stream_corrupt_db_fails_closed` - A corrupted database must fail startup closed instead of starting empty.
- `rust_stream_legacy_layout_fails_closed` - An unrecognized legacy storage layout must fail closed instead of being silently adopted.
- `rust_stream_restart_preserves_events_and_group_progress` - Restart must preserve both the event log and group progress.
- `rust_stream_warm_start_auto_restore` - A warm start must restore existing streams without manual re-creation.
- `rust_stream_large_volume_read_back` - A large volume of events must read back complete and in order.
- `rust_stream_fetch_after_restart` - Groups must keep fetching from their position after a restart.
- `rust_stream_persistent_state_after_mass_ack` - Mass ack state must persist exactly across a restart.
- `rust_stream_log_retention` - Retention must clamp the log and still serve consistent reads.
- `rust_stream_clamp_head_with_high_pending` - Clamping the log head under high pending must not lose or duplicate deliveries.
- `rust_stream_retention_override_via_create_options_enforces_max_bytes` - A max-bytes retention override must actually be enforced.
- `rust_stream_seek_beginning_end` - Seeking to beginning and end must reposition group consumption.
- `rust_stream_seek_cancels_inflight_fetch` - A seek must cancel any in-flight fetch.
- `rust_stream_seek_to_beginning_then_refetch_returns_all_messages` - Seeking to the beginning then refetching must return every message.
- `rust_stream_seek_clears_dls_and_unblocks_parked_keys` - A seek must clear the DLS and unblock parked keys.
- `rust_stream_per_key_ordering_same_key_serial` - Same-key messages must be delivered serially.
- `rust_stream_per_key_ordering_different_keys_parallel` - Different keys must be delivered in parallel.
- `rust_stream_per_key_ordering_ack_unblocks_blocked` - Acking must unblock the next batch of the same key.
- `rust_stream_per_key_ordering_no_key_unaffected` - Keyless messages must be unaffected by per-key gating.
- `rust_stream_per_key_ordering_park_all_same_key` - Parking all messages of a key must not stall other keys.
- `rust_stream_per_key_ordering_timeout_does_not_break_ordering` - A delivery timeout must not break per-key ordering.
- `rust_stream_per_key_ordering_mixed_key_and_no_key` - Keyed and keyless traffic must interleave correctly.
- `rust_stream_per_key_ordering_stress` - Per-key ordering must hold under sustained load.
- `rust_stream_per_key_ordering_consumer_receives_same_key_in_publication_order` - A consumer must receive same-key messages in strict publication order.
- `rust_stream_blocked_prefix_restart` - Confirmed independent keys must not reappear after restart with a held prefix and a lagging group.
- `rust_stream_sparse_backlog_batches_per_key` - A key's backlog must be delivered as one batch even when thousands of other events separate its entries.
- `rust_stream_sparse_backlog_restart` - Events confirmed far ahead of discovery must not reappear after a restart, and the rest must be delivered exactly once.
- `rust_stream_pages_favor_key_backlog` - When more keys are ready than a response can hold, each granted key must receive its waiting backlog and skipped keys must lead the next response.
- `rust_stream_dls_peek_after_park` - Parked messages must be visible in a DLS peek.
- `rust_stream_dls_move_to_stream_redelivers` - Moving a DLS entry back to the stream must redeliver it.
- `rust_stream_dls_move_to_stream_preserves_order` - Moving several DLS entries back must preserve their order.
- `rust_stream_dls_delete_removes_entry` - Deleting a DLS entry must remove it permanently.
- `rust_stream_dls_purge_clears_all` - Purging the DLS must clear every entry.
- `rust_stream_dls_auto_unblock_on_last_entry` - Removing the final blocking DLS entry must unblock the key.
- `rust_stream_dls_persistence_across_restart` - DLS contents must survive a restart.
- `rust_stream_keyless_dls_not_redelivered_after_restart` - Keyless DLS messages must not be redelivered after a restart.
- `rust_stream_dls_move_to_stream_survives_restart` - A DLS move back to the stream must survive a restart.
- `rust_stream_dls_under_load_with_max_deliveries` - DLS parking must stay correct under load with max deliveries configured.
- `rust_stream_publish_nonexistent_stream` - Publishing to a missing stream must fail.
- `rust_stream_batch_publish_single_item` - A single-item batch publish must behave like a plain publish.
- `rust_stream_batch_publish_multiple_items` - A multi-item batch publish must store every item in order.
- `rust_stream_batch_publish_with_keys` - A batch publish must preserve per-item keys.
- `rust_stream_batch_publish_empty` - An empty batch publish must be handled gracefully.
- `rust_stream_batch_publish_nonexistent_stream` - Batch publishing to a missing stream must fail.
- `rust_stream_concurrent_publish_preserves_contiguous_seqs` - Concurrent publishers must still receive contiguous, gapless sequences.
- `rust_stream_rejected_publish_does_not_commit_sequence` - A publish rejected at admission must not consume a sequence number.
- `rust_stream_bounded_storage_queue_waits_without_dropping_publishes` - A full storage queue must backpressure publishers instead of dropping writes.
- `rust_stream_read_after_write_consistent` - Every committed publish must be immediately readable, ranges included.
- `rust_stream_shutdown_flushes_messages_and_group_state` - Shutdown must flush both messages and group state.
- `rust_stream_ack_before_leave_does_not_redeliver_acked` - Messages acked before leaving must not be redelivered after a restart.
