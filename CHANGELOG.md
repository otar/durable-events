# Changelog

This file lists the changes of each version. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/). Before version 1.0, a minor version can have breaking changes. **Breaking** marks them.

## [Unreleased]

### Added

- `replay()` filters: `types` (event classes, also their former names), `aggregateUlid`, `until` (the last sequence number, included), `createdFrom`, and `createdBefore`. The event store applies them in SQL. A filter on types or on time examines at most 10,000 sequence numbers in one call to the event store.
- `replay()` returns `done`. `false` means: call `replay()` again with `after: lastSequence`.
- A `ConsumerError` from `replay()` has `sequence`: the sequence number of the failed event.
- `readAll()` of the event store accepts a filter as its third argument, and returns `scannedTo`.
- The option `store` of `configure()`: the default event store instance of the aggregate classes without `storeName`. It is also the default of `replay()`, `redeliver()`, `rebuild()`, `listBehind()`, `skip()`, and `stats()`. The default is `'global'`.
- `static storeName = null`: each call of the class needs `store(name)`. A call without it throws an error with the code `USAGE`.
- The function `stats({ store, binding })`. It returns the values of the RPC method `stats()` for one instance.
- Catch-up for each consumer. If a consumer fails, the other consumers continue. The event store records the position of the failed consumer for this aggregate, in the new table `behind`. Later deliveries of the aggregate leave the consumer out. A catch-up gives it the missing events in version order, and no other consumer runs again.
- The catch-up runs in `redeliver()` and after a later `save()` of the aggregate. The first wait is 1 minute. Each failure doubles it, up to 1 hour.
- The option `consumers` of `redeliver()`: the catch-ups of these consumers at once, without the wait.
- `listBehind(options)`: the consumers that are behind and the stopped deliveries, with the failed event and the last error, without payloads.
- `skip(options)`: skips exactly one failed event, for one consumer or for all consumers of a stopped delivery.
- `stats()` returns `behind` and `oldestBehindSince`.
- `rebuild(options)`: makes the read model of one consumer again, from all events of one instance. `start: true` pauses the live deliveries of the consumer. After 65 seconds, the next call calls the new optional consumer method `reset({ store })` (with `reset: true`). Then it gives all events in the order of storage. When no event is left, the pause ends in the same transaction as the last read. The new table `rebuilds` keeps the state. `stats()` returns `rebuilding`, and `readAll()` returns `rebuilding`.
- `rebuild()` calls `forget()` of the consumer again for each aggregate that `forget()` erased during a page. The event store keeps this list in the table `rebuilds` until these calls succeed.
- `replay()` throws an error for a consumer that a rebuild pauses.
- The RPC methods `startRebuild()`, `rebuildClaim()`, `rebuildAck()`, and `rebuildSkip()` of the event store.
- The RPC methods `claimBehind()`, `ackBehind()`, `dueBehind()`, `listBehind()`, `skip()`, and `activeLeases()` of the event store. `ack()` accepts a report as its fifth argument. `append()`, `ack()`, and `claim()` return `behind` and `due`. `claim()` accepts the aggregate types as its third argument. The table `deliveries` gets the columns `error` and `failed_at`.

### Changed

- **Breaking**: This version removes the `'per-aggregate'` mode and `static defaultStore`. A class with `static defaultStore`, also an inherited one, throws an error with the code `USAGE`.
- **Breaking**: If a consumer fails, the later consumers still get the batch. Version 0.3 stopped the delivery for all consumers, unless the consumer was independent.
- **Breaking**: If each consumer of a batch fails, the delivery stops. The events before the first failed event count as delivered. The next delivery gives the events from the first failed event again to all consumers. Version 0.3 gave the whole batch again.
- **Breaking**: An event that cannot load stops a delivery or a catch-up just before that event. The consumers get the events before it. Version 0.3 stopped before the page of that event.
- **Breaking**: This version removes `static independent`. `configure()` throws an error with the code `USAGE` for a consumer with this field.
- **Breaking**: `configure()` throws an error for two consumers with the same class name, and for a consumer class without a name. The event store keeps the position of a consumer by its class name.
- **Breaking**: `ConsumerError.undelivered` is empty if only some consumers failed: the failed consumers catch up later. Each item of the `errors` of `redeliver()` has `consumer`.
- **Breaking**: `stats().pendingDeliveries` does not show a failure of only some consumers. Such a failure shows in `stats().behind` and `stats().oldestBehindSince`.
- **Breaking**: If `handleAll()` throws an error, the library gives the same events again, one event for each call, to find the failed event. `ConsumerError.event` is the failed event, and `ConsumerError.events` has only this event. Before, `event` was the first event of the batch, and `events` had all events of the batch. If each call with one event succeeds, there is no error, and `save()` does not throw. The search makes up to one more call for each event of the batch. If `forget()` erases an aggregate of the batch during the call, the error stays as in version 0.3.
- `redeliver()` of an aggregate class also catches up each consumer that is behind for this aggregate. For a ULID of another class, it changes nothing in the event store before it throws `AGGREGATE_TYPE_MISMATCH`.

### Fixed

- `replay()` stopped after the last page without one more read. A `save()` could store a live event while the consumers handled the last page. Then this event could reach a consumer before an earlier replayed event of the same aggregate. Now `replay()` ends only after a read that finds no more events. This costs one more call to the event store for each complete replay.

### Upgrade from 0.3

1. Remove `static defaultStore = 'global'` from your aggregate classes. Nothing else changes for them.
2. For a class with `static defaultStore = 'per-aggregate'`, replace the field with `static storeName = null`. The stored events stay in one instance for each aggregate, with the ULID as the name. Use `store(ulid)` for each call, for example `UserAggregateRoot.store(ulid).forget(ulid)`. Find each call site, also `forget()`: a call without `store()` throws an error.
3. Remove `static independent` from your consumers. Make sure that each consumer has its own class name.
4. Make sure that no consumer reads a read model that an earlier consumer writes. The later consumers now get the events also when an earlier consumer fails.
5. Add `stats().behind` to your alerts. `pendingDeliveries` does not show a failure of only some consumers.
6. Deploy to 100% at once. During the deployment, a Worker of this version can call an event store of version 0.3. After a consumer error, this Worker then stops the delivery for all consumers, as version 0.3 did.

Before a rollback to version 0.3, do these steps in each event store instance. Version 0.3 does not know the tables `behind` and `rebuilds`.

1. Call `rebuild({ consumer })` for each rebuild until `done` is `true`. Then make sure that `stats().rebuilding` is empty.
2. Call `redeliver()` to deliver the stopped deliveries.
3. Call `redeliver({ consumers: [...] })` with all consumer classes until `stats().behind` is 0.
4. Some rows can stay, for example a poison event or a row of a removed consumer. Find them with `listBehind()`. Skip each one with `skip()`, or accept that the consumer does not get these events.

## [0.3.0] - 2026-11-03

### Added

- Delivery in order, with a lease. The event store keeps a delivery cursor and a lease for each aggregate, in the new table `deliveries`. The consumers get the events of each aggregate in version order, at least one time.
- `redeliver(options)` and `AggregateRoot.redeliver(ulid)`. They deliver the events that not all consumers got, for example after a consumer error. Use `redeliver()` in a cron trigger. They need consumers, and `redeliver()` of a class checks the aggregate type.
- `replay(options)`. It gives the stored events of one event store instance to consumers again, in the order of storage. A `ConsumerError` from `replay()` has `resumeAfter`.
- `AggregateRoot.forget(ulid)` and the consumer method `forget(aggregateUlid, aggregateType)`. `forget()` erases the payloads of an aggregate, and the new table `forgotten` keeps its ULID. Then `load()` and `save()` throw an error with the code `AGGREGATE_FORGOTTEN`. A delivery of the aggregate that runs at the same time stops. For a delivery in another request, `forget()` waits until the delivery reports its batch, then it calls `forget()` of the consumers.
- `AggregateRoot.start(ulid?)`: a new, empty aggregate, without a call to the event store.
- `AggregateRoot.fromHistory(ulid, events)` and the getter `unsavedEvents`, for tests of aggregates.
- `static storeName`: one event store instance with a name for all aggregates of a class.
- `store(name)` also has `start()`, `forget()`, and `redeliver()`.
- For consumers: `static independent`, `static replay`, and the batch method `handleAll(events)`.
- The options `locationHint` and `jurisdiction` of `configure()`.
- `DurableEventsError`: the base class of all errors of the library, with a `code`.
- The fields `aggregateType`, `aggregateUlid`, `expectedVersion`, `actualVersion`, and `storedEvents` of `ConcurrencyError`.
- The fields `aggregateUlid`, `events`, `failures`, `undelivered`, and `resumeAfter` of `ConsumerError`, and its method `toJSON()`.
- The RPC methods `ack()`, `claim()`, `undelivered()`, `readAll()`, `forget()`, `activeLease()`, and `stats()` of the event store. A delivery page has 100 events at most.
- Without Vite, a file with the former name of an event class can export the renamed class. Then the stored events with the former name load.
- TypeScript declarations.

### Changed

- **Breaking**: The consumers run in consumer-major order. Each consumer gets all events of a batch, then the next consumer gets them. Version 0.2 gave one event to all consumers, then the next event.
- **Breaking**: The delivery is at least once. After a consumer error, the next `save()` of the aggregate, or `redeliver()`, delivers the events again. Thus a consumer that got the events before gets them again, and each consumer must be safe to run again.
- **Breaking**: If another `save()` of the same aggregate holds the delivery lease, `save()` returns before its events are delivered. The other `save()` delivers them, and it throws the `ConsumerError` if a consumer fails.
- **Breaking**: `recordThat()` does not change your event object. It does not add `meta` to the object, and it does not freeze it. The aggregate and the consumers get a frozen copy, made from the JSON payload. Read the recorded events in `unsavedEvents`.
- **Breaking**: The copy has no private fields (`#name`), the same as an event from `load()`. Thus a getter that reads a private field throws an error also in `recordThat()`.
- **Breaking**: `recordThat()` checks the size of the payload (code `PAYLOAD_TOO_LARGE`). Version 0.2 checked it in `save()`.
- **Breaking**: `recordThat()` throws an error for a property with a symbol key, and for a property that is not enumerable. Version 0.2 ignored these properties. `recordThat()` also throws an error for an own property with the name `constructor`.
- **Breaking**: All errors of the library are a `DurableEventsError` with a `code`. The messages of some errors changed. Use `error.code`, not the message.
- **Breaking**: The constructors of `ConcurrencyError` and `ConsumerError` take one object with the fields.
- **Breaking**: `event`, `events`, and `failures` of a `ConsumerError` are not enumerable. Thus a logger that copies the enumerable properties does not copy the payloads. Log `error.toJSON()`.
- **Breaking**: `configure()` throws an error for an unknown option, for an array as `events`, and for a `binding` that is not the name of a binding.
- **Breaking**: `load()` and `start()` throw an error for a field of an aggregate with the name `ulid`, `version`, `unsavedEvents`, `recordThat`, or `save`.
- **Breaking**: An aggregate class with the field `static store` of version 0.1 causes an error. Version 0.2 used the `'global'` instance for such a class, without an error.
- **Breaking**: If `applyEvents()` throws an error in `recordThat()`, later calls of `recordThat()` and `save()` on this object throw an error. Load the aggregate again.
- **Breaking**: A Vite glob with two event files with the same name causes an error. `formerNames` with the current name of the class causes an error.
- `recordThat()` accepts a frozen event and read-only properties again.
- For a retryable error, each call to the event store tries 3 times at most, with a wait between the tries and a new stub. Version 0.2 tried only `append()` one more time.
- Without consumers, `save()` does not ask for a lease. Then the event store records no delivery.
- `append()` of the event store accepts a lease token, and it returns the delivery and `storedCount`. It throws a `TypeError` for a batch that is not valid.
- The event store adds the tables `deliveries` and `forgotten` itself, at its first call. The stored events of an aggregate without a delivery row count as delivered.

### Fixed

- If the response of the store call was lost, and the code did not call `save()` again, no consumer got the events. Now the next `save()` of the aggregate, or `redeliver()`, delivers them.
- If the Worker stopped after the store call, the consumers did not get the events. Now the lease expires after 60 seconds, and the next `save()` or `redeliver()` delivers the events.
- Two `save()` calls of the same aggregate at the same time sometimes delivered the events out of version order. Also, the later consumers got the events of a reactor `save()` before the event that started the reactor. Now the lease keeps the version order.
- After a retry, `append()` compared only the last stored event of the batch. Now it compares each stored event of the batch, and it returns `storedCount`. After a `ConcurrencyError`, `error.storedEvents` has the stored events, and the aggregate removes them from its new events.
- In `recordThat()`, `applyEvents()` got your event object, with its private fields. `load()` gives an event without them. Now both give the same values.
- A circular payload or a very deep payload threw a `RangeError`. Now `recordThat()` throws an error with the code `USAGE`.
- An async `applyEvents()` or an async upcaster caused an unhandled promise rejection.
- An own property with the name `constructor` hid the class of an event.

### Upgrade from 0.2 to 0.3

1. Make sure that each consumer is safe to run again for the same event. A consumer must not depend on the order of the calls. For example, keep the version of each row of a read model. Change a row only for a newer event (see `UserProjection` in the README).
2. Use `error.code` for the errors of the library.
3. If your code reads `meta` from the object that it gave to `recordThat()`, read `unsavedEvents` instead.
4. Rename the fields of your aggregates that have the names `ulid`, `version`, `unsavedEvents`, `recordThat`, or `save`.
5. Deploy the new version to 100% at once, not as a gradual deployment. Versions 0.2 and 0.3 deliver in different ways: a Worker of version 0.2 delivers without the lease.
6. To deliver stopped deliveries without a new `save()`, add a cron trigger with `redeliver()` (see Delivery in the README).

The event store makes the new tables itself. Thus no new migration is necessary. The events of version 0.2 count as delivered, and no consumer gets them again. To give them to a new consumer, use `replay()`. During the deployment, a Worker of version 0.3 can call an event store that still runs version 0.2. Then `save()` delivers its events without a lease, as version 0.2 did.

## [0.2.0] - 2026-11-03

### Added

- Upcasters. Each function in `static upcasters` of an event class changes a stored payload by one version. `load()` runs the missing steps. The event store keeps the schema version of each event, in the new column `schema_version`.
- Former names. The stored events with a name from `static formerNames` load as the renamed class. This works for event classes (with Vite globs) and for aggregate classes.
- `store(name).load(ulid)`: an event store instance with a name from your code.
- Pages in `load()`. The event store sends the events of an aggregate in pages of 16 MiB or less.
- `isUlid(value)`.
- The MIT license.

### Changed

- **Breaking**: `static store` is now `static defaultStore`, because `store()` is now a method.
- **Breaking**: The `load()` method of the event store returns `{ rows, complete }`, not an array.
- **Breaking**: `recordThat()` throws an error for a read-only property, and a clear error for a frozen or a sealed event. Version 0.3 accepts them again.
- `recordThat()` in `applyEvents()` throws an error.
- `meta.type` and `meta.aggregateType` are the current class names, also for a stored event with a former name.

### Fixed

- `load()` failed for an aggregate with more than 32 MiB of events, because of the limit of one RPC result. Now it reads pages.
- A retry with more events than the stored part of a batch did not store the rest, and these events were lost. Now the event store stores the rest of the batch.
- A reset of the Durable Object during `save()`, for example after a deploy, caused an error. Now `save()` calls `append()` one more time.
- If the client disconnected, the runtime sometimes canceled the consumers after the events were stored. Now `save()` registers its work with `waitUntil()`, and the consumers get up to 30 seconds more.
- `recordThat()` froze the objects of your code, for example an array in the payload. Now the event gets its own copies.

### Upgrade from 0.1 to 0.2

1. Rename `static store` to `static defaultStore` in each aggregate class. Version 0.2 ignores the old field and uses `'global'`. If the old field is there, version 0.3 throws an error.
2. Deploy version 0.2 to 100% at once, because the shape of the `load()` result of the event store changed.

The event store adds the column `schema_version` itself. The events of version 0.1 have schema version 1.

## [0.1.0] - 2026-11-02

### Added

- The first version of the library, and its design log `docs/syntax-plan.md`.
- `EventStore`: a SQLite-backed Durable Object with one `events` table. Export it from your Worker entry.
- `AggregateRoot` with `load(ulid)`, `recordThat(event)`, `save()`, `applyEvents(event)`, `ulid`, and `version`.
- `static store`: `'global'` for one instance for all aggregates, or `'per-aggregate'` for one instance for each aggregate. `static binding` selects another binding.
- A version check in `save()`. After a conflict, `save()` throws a `ConcurrencyError` and stores nothing.
- `EventConsumer` with `handle(event)`. After the store call, `save()` calls each consumer for each new event. If a consumer fails, `save()` throws a `ConsumerError`.
- `configure({ events, consumers, binding })`. The events come from a Vite glob, or from a function with a template string import. The consumers come from a Vite glob or from an array.
- Plain event classes. The library adds a read-only `event.meta` and freezes the event. The payload must have only JSON values, and 1,900,000 bytes or less.
- `ulid()`.
- A check at start-up that the build tool kept the class names.
- A retry of `append()` after a lost response does not store the events two times.
- One `save()` at a time for one aggregate object. An event that `recordThat()` adds during `save()` stays for the next `save()`.

[0.3.0]: https://github.com/otar/durable-events/compare/a583443...v0.3.0
[0.2.0]: https://github.com/otar/durable-events/compare/4664d85...a583443
[0.1.0]: https://github.com/otar/durable-events/commits/4664d85
