import { config, eventClass } from './config.js';
import { ConsumerError, DurableEventsError, metaOf } from './errors.js';
import { EventConsumer } from './event-consumer.js';
import { ownList, rebuild } from './events.js';
import { callStore } from './store.js';
import { isUlid, ulid } from './ulid.js';

// The maximum number of events in one page of replay().
const REPLAY_PAGE = 1000;

// forget() waits up to this time for a delivery in another request. A lease expires after one minute.
const FORGET_WAIT_MS = 70_000;
const FORGET_POLL_MS = 250;

// The deliveries and catch-ups that run in this isolate: the key of the aggregate, and a set of lease tokens.
const active = new Map();

// The aggregates that forget() erased in this isolate. A delivery or replay() in this isolate
// gives them no more events, also from a batch that it has in memory already.
const forgotten = new Set();

/**
 * Gives the events of one aggregate to the consumers, in version order, while the caller holds the
 * delivery lease. All consumers that are not behind have the events up to version `delivered`. `events` are
 * the events after it that the caller has in memory. `behind` are the consumers that the delivery leaves out,
 * or undefined for an event store of version 0.3. `loadError`: an event after `events` cannot load.
 * Returns the number of delivered events, and the consumers whose catch-up can start now.
 */
export async function deliver({ locator, aggregateType, aggregateTypes, aggregateUlid, token, delivered, events, behind, loadError = null }) {
    const key = keyOf(locator, aggregateUlid);
    const isForgotten = () => forgotten.has(key);

    // An event store of version 0.3 has no table behind. Then a consumer error stops the delivery for all consumers.
    const isolated = Array.isArray(behind);
    const failures = [];
    let left = new Set(behind ?? []);
    let due = [];
    let count = 0;
    let batch = events.filter((event) => event.meta.version > delivered);

    // Other calls stored events before these events, and nobody delivered them yet.
    // The event store sends them first, in pages.
    if (batch.length > 0 && batch[0].meta.version !== delivered + 1) {
        batch = [];
        loadError = null;
    }

    addActive(key, token);

    try {
        while (true) {
            let version = delivered;
            let report;

            if (batch.length > 0) {
                const consumers = config.consumers.filter((consumer) => !left.has(consumer.constructor.name));
                const failed = [];
                const stop = await runConsumers(consumers, batch, failed, isForgotten, isolated);

                if (stop || (failed.length > 0 && failed.length >= consumers.length)) {
                    throw stopError(batch, failures, failed, stop, delivered);
                }

                if (failed.length > 0) {
                    // Each failed consumer gets its own position: the version before its failed event.
                    // The other consumers continue, and the failed ones catch up later.
                    report = {
                        behind: failed.map((failure) => ({
                            consumer: failure.consumer,
                            position: failure.event.meta.version - 1,
                            error: errorOf(failure.cause),
                        })),
                    };

                    failures.push(...failed);
                }

                version = batch.at(-1).meta.version;
                count += batch.length;
            }

            // An event that cannot load stops the delivery after the events before it. The cursor stays just
            // before that event, thus listBehind() shows it as the failed event, and skip() skips it.
            if (loadError) {
                if (version > delivered) {
                    await callStore(locator, 'ack', aggregateUlid, token, version, false, ...(report ? [report] : []));
                    delivered = version;
                }

                throw loadError;
            }

            // After forget(), this ack() frees the lease, and the event store gives no more events.
            const result = await callStore(locator, 'ack', aggregateUlid, token, version, false, ...(report ? [report] : []));

            if (isolated && Array.isArray(result.behind)) {
                left = new Set(result.behind);
                due = result.due ?? [];
            }

            // No rows: the delivery is complete. Not owned: another call has the lease now, and it delivers the rest.
            if (!result.owned || result.rows.length === 0 || isForgotten()) {
                break;
            }

            delivered = version;
            ({ events: batch, error: loadError } = await loadRows(result.rows, aggregateType, aggregateUlid, aggregateTypes));
        }
    } catch (error) {
        // Free the lease at once, so that the next save() or redeliver() can deliver these events again.
        // After a stop, all consumers of the round have the events before the first failed event.
        // If this call also fails, the lease expires after one minute.
        const position = Math.max(delivered, error.stopAt ?? delivered);
        const report = isolated ? [{ error: errorOf(error instanceof ConsumerError ? error.cause : error, error.consumer) }] : [];
        const released = await callStore(locator, 'ack', aggregateUlid, token, position, true, ...report).catch(() => null);
        hide(error, 'due', Array.isArray(released?.due) ? released.due : due);
        throw error;
    } finally {
        removeActive(key, token);
    }

    if (failures.length > 0) {
        // Only some consumers failed. All other consumers got the events, and the failed ones catch up later.
        // Also after forget(): the error can be the error of forget() of a consumer, the signal to call it again.
        throw hide(new ConsumerError({ ...failures[0], failures }), 'due', due);
    }

    return { count, due };
}

// The error when each consumer of a round fails, or when a consumer fails without isolation (version 0.3).
// With isolation, each consumer handled the events before its own failed event. Thus all of them have the
// events before the first failed event, and the cursor moves to just before it (stopAt).
function stopError(batch, failures, failed, stop, delivered) {
    const first = stop ?? failed.reduce((earliest, failure) => (failure.event.meta.version < earliest.event.meta.version ? failure : earliest));
    const stopAt = stop ? delivered : first.event.meta.version - 1;
    const error = new ConsumerError({
        ...first,
        failures: [...failures, ...failed],
        undelivered: batch.filter((event) => event.meta.version > stopAt).map(metaOf),
    });

    return hide(error, 'stopAt', stopAt);
}

/**
 * Gives events to the consumers without a lease, as version 0.2 did. During a deployment, a Worker of this
 * version can call an event store of version 0.2, which has no lease. Returns the number of delivered events.
 */
export async function deliverWithoutLease(events) {
    const failures = [];
    const stop = await runConsumers(config.consumers, events, failures, () => false);

    if (stop) {
        throw new ConsumerError({ ...stop, failures, undelivered: events.map(metaOf) });
    }

    return events.length;
}

/**
 * Delivers the events of one aggregate that not all consumers got. Returns the number of delivered events.
 * Returns 0 if there is nothing to deliver, or if another call delivers the events now.
 * With aggregateTypes, the stored aggregate type must be one of these names.
 */
export async function redeliverAggregate(locator, aggregateType, aggregateUlid, aggregateTypes) {
    requireConsumers('redeliver');

    const { count } = await redeliverShared(locator, aggregateType, aggregateUlid, aggregateTypes);
    return count;
}

/**
 * For AggregateRoot.redeliver(ulid): delivers the stopped delivery of one aggregate, then catches up each
 * consumer that was behind, without the wait after a failure. Throws the first error after all of them ran.
 */
export async function redeliverAll(locator, aggregateType, aggregateUlid, aggregateTypes) {
    requireConsumers('redeliver');

    const errors = [];
    let count = 0;
    let behind = [];

    try {
        ({ count, behind } = await redeliverShared(locator, aggregateType, aggregateUlid, aggregateTypes));
    } catch (error) {
        // The ULID belongs to an aggregate of another class: nothing changed, and no catch-up runs.
        if (error.code === 'AGGREGATE_TYPE_MISMATCH') {
            throw error;
        }

        errors.push(error);
        behind = error.behind ?? [];
    }

    for (const consumer of config.consumers) {
        const name = consumer.constructor.name;

        if (!behind.includes(name)) {
            continue;
        }

        try {
            count += await catchUp(locator, aggregateType, aggregateUlid, name, { force: true, aggregateTypes });
        } catch (error) {
            errors.push(error);
        }
    }

    if (errors.length > 0) {
        throw errors[0];
    }

    return count;
}

// Claims the delivery lease of one aggregate and delivers its stopped delivery. Returns the number of
// delivered events and the consumers that were behind before the delivery. An error has them in error.behind.
async function redeliverShared(locator, aggregateType, aggregateUlid, aggregateTypes) {
    const token = ulid();
    const claim = await callStore(locator, 'claim', aggregateUlid, token, ...(aggregateTypes ? [aggregateTypes] : []));

    // The event store checks the aggregate type before the lease, thus nothing changed.
    if (claim.mismatch) {
        throw mismatchError(aggregateUlid, claim.mismatch, aggregateType);
    }

    const behind = claim.behind ?? [];

    if (!claim.claimed) {
        return { count: 0, behind };
    }

    try {
        let loaded;

        try {
            loaded = await loadRows(claim.rows, aggregateType, aggregateUlid, aggregateTypes);
        } catch (error) {
            const report = Array.isArray(claim.behind) ? [{ error: errorOf(error) }] : [];
            await callStore(locator, 'ack', aggregateUlid, token, claim.delivered, true, ...report).catch(() => {});
            throw error;
        }

        const { count } = await deliver({
            locator,
            aggregateType,
            aggregateTypes,
            aggregateUlid,
            token,
            delivered: claim.delivered,
            events: loaded.events,
            loadError: loaded.error,
            behind: claim.behind,
        });

        return { count, behind };
    } catch (error) {
        throw hide(error, 'behind', behind);
    }
}

/**
 * Gives one consumer that is behind for one aggregate the events that it did not get, in version order.
 * No other consumer runs. Without force, the wait after the last failure must be over.
 * Returns the number of delivered events. Returns 0 if another call runs the catch-up now.
 */
export async function catchUp(locator, aggregateType, aggregateUlid, name, { force = false, aggregateTypes } = {}) {
    const consumer = config.consumers.find((item) => item.constructor.name === name);

    // A consumer that is not in configure() any more keeps its rows, but it gets no events.
    if (!consumer) {
        return 0;
    }

    const key = keyOf(locator, aggregateUlid);
    const isForgotten = () => forgotten.has(key);
    const token = ulid();
    let result = await callStore(locator, 'claimBehind', aggregateUlid, name, token, force, ...(aggregateTypes ? [aggregateTypes] : []));

    // The event store checks the aggregate type before the lease, thus nothing changed.
    if (result.mismatch) {
        throw mismatchError(aggregateUlid, result.mismatch, aggregateType);
    }

    if (!result.claimed || result.finished) {
        return 0;
    }

    let position = result.position;
    let count = 0;

    addActive(key, token);

    try {
        while (result.rows.length > 0 && !isForgotten()) {
            const { events, error: loadError } = await loadRows(result.rows, aggregateType, aggregateUlid, aggregateTypes);
            const failure = events.length > 0 ? await callConsumer(consumer, events, isForgotten) : null;

            if (failure) {
                await callStore(locator, 'ackBehind', aggregateUlid, name, token, failure.event.meta.version - 1, errorOf(failure.cause)).catch(() => {});
                throw new ConsumerError({ consumer: name, ...failure, failures: [{ consumer: name, ...failure }] });
            }

            count += events.length;
            position = events.at(-1)?.meta.version ?? position;

            // An event that cannot load: the consumer has the events before it, and the row shows that event as failed.
            if (loadError) {
                await callStore(locator, 'ackBehind', aggregateUlid, name, token, position, errorOf(loadError)).catch(() => {});
                throw loadError;
            }

            result = await callStore(locator, 'ackBehind', aggregateUlid, name, token, position);

            if (!result.owned) {
                break;
            }
        }

        // After forget() in this isolate: this call deletes the row of the forgotten aggregate.
        if (isForgotten()) {
            await callStore(locator, 'ackBehind', aggregateUlid, name, token, position).catch(() => {});
        }
    } finally {
        removeActive(key, token);
    }

    return count;
}

/**
 * Delivers the events that not all consumers got, for the aggregates of one event store instance: first the
 * stopped deliveries, then the catch-ups of the consumers that are behind. Use it in a cron trigger.
 * With consumers, it runs only the catch-ups of these consumers, without the wait after a failure.
 */
export async function redeliver(options = {}) {
    checkOptions('redeliver', options, ['store', 'binding', 'limit', 'consumers']);
    const { store = config.store, binding = config.binding, limit = 100, consumers } = options;

    if (!Number.isInteger(limit) || limit < 1) {
        throw usage(`redeliver() needs "limit" as an integer of 1 or more, not ${limit}.`);
    }

    requireConsumers('redeliver');

    const names = consumers === undefined ? null : configuredNames('redeliver', consumers);
    const locator = { binding, name: store };
    const result = { aggregates: 0, events: 0, errors: [] };

    if (names === null) {
        for (const { aggregateUlid, aggregateType } of await callStore(locator, 'undelivered', limit)) {
            try {
                result.events += await redeliverAggregate(locator, aggregateType, aggregateUlid);
                result.aggregates++;
            } catch (error) {
                result.errors.push({ aggregateUlid, consumer: null, error });
            }
        }
    }

    const force = names !== null;
    const failed = new Set();
    let due;

    try {
        due = await callStore(locator, 'dueBehind', limit, names ?? config.consumers.map((consumer) => consumer.constructor.name), force);
    } catch (error) {
        // An event store of version 0.3, during a deployment, has no table behind, thus no catch-up to run.
        if (String(error?.message).includes('dueBehind')) {
            return result;
        }

        throw error;
    }

    let started = 0;

    for (const { aggregateUlid, aggregateType, consumer } of due) {
        // Without the option consumers, a failed catch-up stops the other catch-ups of the same consumer in this
        // call. Thus an outage of the storage of one consumer costs few writes.
        if (failed.has(consumer)) {
            continue;
        }

        // dueBehind() gives up to limit rows for each consumer. limit is the number of catch-ups for one call.
        if (started >= limit) {
            break;
        }

        started++;

        try {
            result.events += await catchUp(locator, aggregateType, aggregateUlid, consumer, { force });
            result.aggregates++;
        } catch (error) {
            result.errors.push({ aggregateUlid, consumer, error });

            if (!force) {
                failed.add(consumer);
            }
        }
    }

    return result;
}

/**
 * Lists the consumers that are behind, and the stopped deliveries (consumer null), without payloads.
 */
export async function listBehind(options = {}) {
    checkOptions('listBehind', options, ['store', 'binding', 'consumer', 'limit', 'after']);
    const { store = config.store, binding = config.binding, consumer, limit = 50, after } = options;

    if (!Number.isInteger(limit) || limit < 1) {
        throw usage(`listBehind() needs "limit" as an integer of 1 or more, not ${limit}.`);
    }

    let cursor = null;

    if (after !== undefined && after !== null) {
        try {
            cursor = JSON.parse(after);
        } catch {
            cursor = undefined;
        }

        if (!Array.isArray(cursor) || cursor.length !== 2 || !cursor.every((part) => typeof part === 'string')) {
            throw usage('listBehind() needs "after" as the "next" value of an earlier call.');
        }
    }

    const name = consumer === undefined ? null : consumerName('listBehind', consumer);
    const result = await callStore({ binding, name: store }, 'listBehind', name, limit, cursor);

    return { rows: result.rows, next: result.next === null ? null : JSON.stringify(result.next) };
}

/**
 * Skips exactly one event: the failed event of a consumer that is behind, or, without a consumer, the failed
 * event of a stopped delivery for all consumers. The version must be the version after the position.
 */
export async function skip(options = {}) {
    checkOptions('skip', options, ['store', 'binding', 'consumer', 'aggregateUlid', 'version']);
    const { store = config.store, binding = config.binding, consumer, aggregateUlid, version } = options;

    if (!isUlid(aggregateUlid)) {
        throw new DurableEventsError('INVALID_ULID', `durable-events: "${aggregateUlid}" is not a valid ULID.`);
    }

    if (!Number.isInteger(version) || version < 1) {
        throw usage(`skip() needs "version" as an integer of 1 or more, not ${version}.`);
    }

    const name = consumer === undefined ? null : consumerName('skip', consumer);
    const { next, ...result } = await callStore({ binding, name: store }, 'skip', aggregateUlid, version, name);

    if (next === false) {
        throw usage(`skip() skips only the event after the position ${result.position}: version ${result.position + 1}, not ${version}.`);
    }

    return result;
}

/**
 * Makes the read model of one consumer again, from all events of one event store instance. start: true pauses
 * the live deliveries of the consumer in this instance. After 65 seconds, the next call runs reset() of the
 * consumer (with reset: true) and gives all events in the order of storage. Each later call continues. When no
 * event is left, the pause ends in the same transaction as the last read. Returns { done, events, lastSequence }.
 */
export async function rebuild(options = {}) {
    checkOptions('rebuild', options, ['consumer', 'start', 'reset', 'skip', 'limit', 'store', 'binding']);
    const { consumer: Consumer, start = false, reset = false, skip: skipSequence, limit = 500, store = config.store, binding = config.binding } = options;
    const instance = config.consumers.find((consumer) => consumer.constructor === Consumer);

    if (!instance) {
        throw usage('rebuild() needs "consumer" as a consumer class of configure().');
    }

    if (Consumer.replay === false) {
        throw usage(`${Consumer.name} has static replay = false, thus rebuild() does not run it.`);
    }

    if (reset && !start) {
        throw usage('rebuild() accepts reset: true only together with start: true.');
    }

    if (reset && typeof instance.reset !== 'function') {
        throw usage(`${Consumer.name} has no reset() method, thus rebuild() cannot reset it.`);
    }

    if (!Number.isInteger(limit) || limit < 1) {
        throw usage(`rebuild() needs "limit" as an integer of 1 or more, not ${limit}.`);
    }

    if (skipSequence !== undefined && (!Number.isInteger(skipSequence) || skipSequence < 1)) {
        throw usage(`rebuild() needs "skip" as the sequence of the failed event, not ${skipSequence}.`);
    }

    const locator = { binding, name: store };
    const name = Consumer.name;

    if (start) {
        await callStore(locator, 'startRebuild', name, reset);
    }

    if (skipSequence !== undefined) {
        const skipped = await callStore(locator, 'rebuildSkip', name, skipSequence);

        if (!skipped.skipped) {
            throw usage(`rebuild() can skip only the failed event of the rebuild (sequence ${skipped.failedSequence ?? 'none'}), not sequence ${skipSequence}.`);
        }
    }

    const token = ulid();
    let result = await callStore(locator, 'rebuildClaim', name, token, Math.min(limit, REPLAY_PAGE));

    if (!result.claimed) {
        const state = result.waiting ? { waiting: true } : result.busy ? { busy: true } : {};
        return { done: Boolean(result.missing), events: 0, lastSequence: result.position ?? 0, ...state };
    }

    const isForgotten = (event) => forgotten.has(keyOf(locator, event.meta.aggregateUlid));
    const pageSize = () => Math.min(limit - count, REPLAY_PAGE) || 1;
    let position = result.position;
    let count = 0;
    let released = false;

    // The aggregates for which this call called forget() of the consumer again. The next report names them,
    // and the event store then removes them from its list.
    let forgotDone = [];
    const takeForgotDone = () => {
        const list = forgotDone;
        forgotDone = [];
        return list;
    };

    // forget() in another request can erase an aggregate of a page after the consumer wrote it. The event store
    // keeps these aggregates in pending_forget, in the same transaction as the position, until a report names them.
    const forgetPending = async (pending) => {
        for (const { aggregateUlid, aggregateType } of pending ?? []) {
            if (forgotDone.includes(aggregateUlid)) {
                continue;
            }

            try {
                await instance.forget(aggregateUlid, aggregateType);
            } catch (cause) {
                throw new ConsumerError({ consumer: name, aggregateUlid, cause, failures: [{ consumer: name, cause }] });
            }

            forgotDone.push(aggregateUlid);
        }
    };

    try {
        if (result.phase === 'pausing') {
            // A crash after reset() and before the next call runs reset() again. No event was given yet.
            if (result.reset) {
                await instance.reset({ store });
            }

            result = await callStore(locator, 'rebuildAck', name, token, { position, limit: pageSize() });
        }

        while (true) {
            await forgetPending(result.pendingForget);

            if (result.owned === false || result.finished || result.missing) {
                break;
            }

            const rows = result.rows;

            if (rows.length === 0) {
                // Only the forget() calls were left. This report names them, and the event store ends the rebuild.
                if (forgotDone.length === 0) {
                    break;
                }

                result = await callStore(locator, 'rebuildAck', name, token, { position, forgotDone: takeForgotDone(), limit: pageSize() });
                continue;
            }

            const { events, failedRow, error: loadError } = await loadRows(rows, null, null);
            const ulids = [...new Set(rows.map((row) => row.aggregate_ulid))];
            const failure = events.length > 0 ? await callConsumer(instance, events, isForgotten) : null;

            // A consumer error, or an event that cannot load. The event store records the sequence of the failed
            // event, so that rebuild({ skip }) can skip it, and the consumer stays paused.
            if (failure || loadError) {
                const failed = failure ? rows.find((row) => row.event_ulid === failure.event.meta.eventUlid) : failedRow;
                const index = rows.indexOf(failed);
                const before = index > 0 ? rows[index - 1].sequence : position;
                const cause = failure ? failure.cause : loadError;

                released = true;
                const reported = await callStore(locator, 'rebuildAck', name, token, {
                    position: before,
                    ulids,
                    forgotDone: takeForgotDone(),
                    failure: { sequence: failed.sequence, error: errorOf(cause) },
                }).catch(() => null);

                // The event store keeps the list. This call erases the data at once, and the next call reports it.
                await forgetPending(reported?.pendingForget).catch(() => {});

                if (failure) {
                    throw new ConsumerError({ consumer: name, ...failure, failures: [{ consumer: name, ...failure }], resumeAfter: before, sequence: failed.sequence });
                }

                throw Object.assign(loadError, { sequence: failed.sequence });
            }

            count += events.length;
            position = rows.at(-1).sequence;

            const release = count >= limit;
            result = await callStore(locator, 'rebuildAck', name, token, { position, ulids, forgotDone: takeForgotDone(), release, limit: pageSize() });

            if (release) {
                // The forget() calls of this page run now. The next call reports them.
                await forgetPending(result.pendingForget);
                break;
            }
        }
    } catch (error) {
        if (!released) {
            await callStore(locator, 'rebuildAck', name, token, { position, forgotDone: takeForgotDone(), release: true }).catch(() => {});
        }

        throw error;
    }

    return { done: Boolean(result.finished || result.missing), events: count, lastSequence: position };
}

/**
 * Returns the size of the database, the last sequence number, and the number of aggregates with a delivery
 * that is not complete, for one event store instance.
 */
export async function stats(options = {}) {
    checkOptions('stats', options, ['store', 'binding']);
    const { store = config.store, binding = config.binding } = options;

    return callStore({ binding, name: store }, 'stats');
}

/**
 * Gives the stored events of one event store instance to consumers again, in the order of storage.
 * Use it to make a read model again, or to start a new consumer. The consumers must be safe to run
 * again for the same event. Returns the last sequence number, for the next call with `after`.
 */
export async function replay(options = {}) {
    checkOptions('replay', options, [
        'consumers', 'store', 'binding', 'after', 'until', 'limit', 'types', 'aggregateUlid', 'createdFrom', 'createdBefore',
    ]);
    const { consumers, store = config.store, binding = config.binding, after = 0, until, limit = Infinity } = options;

    if (!Number.isInteger(after) || after < 0) {
        throw usage(`replay() needs "after" as an integer of 0 or more, not ${after}.`);
    }

    if (until !== undefined && (!Number.isInteger(until) || until < after)) {
        throw usage(`replay() needs "until" as an integer that is not less than "after" (${after}), not ${until}.`);
    }

    if (limit !== Infinity && (!Number.isInteger(limit) || limit < 1)) {
        throw usage(`replay() needs "limit" as an integer of 1 or more, not ${limit}.`);
    }

    const filter = await replayFilter(options);
    const instances = replayConsumers(consumers);
    const locator = { binding, name: store };
    const isForgotten = (event) => forgotten.has(keyOf(locator, event.meta.aggregateUlid));
    let sequence = after;
    let count = 0;
    let done = false;

    while (count < limit) {
        if (until !== undefined && sequence >= until) {
            done = true;
            break;
        }

        const page = await callStore(locator, 'readAll', sequence, Math.min(REPLAY_PAGE, limit - count), ...(filter ? [filter] : []));
        const paused = instances.find((consumer) => page.rebuilding?.includes(consumer.constructor.name));

        // A rebuild gives all events to this consumer in order. A replay at the same time can break the order.
        if (paused) {
            throw usage(`a rebuild of ${paused.constructor.name} runs in this instance, thus replay() does not run it.`);
        }

        // An event store of version 0.3 ignores the filter. Thus each row is checked here again.
        const rows = filter ? page.rows.filter((row) => matches(row, filter)) : page.rows;

        if (rows.length > 0) {
            const events = await rebuildRows(rows, null, null);
            const failures = [];
            const stop = await runConsumers(instances, events, failures, isForgotten);

            if (stop || failures.length > 0) {
                const failure = stop ?? failures[0];
                const failed = rows.find((row) => row.event_ulid === failure.event.meta.eventUlid);

                // All consumers have the events up to resumeAfter.
                throw new ConsumerError({ ...failure, failures, resumeAfter: sequence, sequence: failed.sequence });
            }

            count += rows.length;
        }

        sequence = Math.max(sequence, page.scannedTo ?? page.rows.at(-1)?.sequence ?? sequence);

        // The end is a read without rows, after the consumers handled the earlier rows. Thus an event that a
        // save() stores after this read gets its live delivery after replay() wrote the earlier events.
        if (page.rows.length === 0 && page.complete) {
            done = true;
            break;
        }
    }

    // The limit and until can stop at the same event.
    if (until !== undefined && sequence >= until) {
        done = true;
    }

    return { lastSequence: until === undefined ? sequence : Math.min(sequence, until), events: count, done };
}

// The filter for readAll(), or undefined. Event classes become their stored names, also the former names.
async function replayFilter({ types, aggregateUlid, until, createdFrom, createdBefore }) {
    if ([types, aggregateUlid, until, createdFrom, createdBefore].every((value) => value === undefined)) {
        return undefined;
    }

    const filter = {};

    if (types !== undefined) {
        if (!Array.isArray(types) || types.length === 0) {
            throw usage('replay() needs "types" as an array of event classes.');
        }

        const names = new Set();

        for (const EventClass of types) {
            const known = typeof EventClass === 'function' && await eventClass(EventClass.name).catch(() => null);

            if (known !== EventClass) {
                throw usage(`${EventClass?.name ?? EventClass} in "types" is not an event class from the events folder.`);
            }

            names.add(EventClass.name);
            ownList(EventClass, 'formerNames').forEach((name) => names.add(name));
        }

        filter.types = [...names];
    }

    if (aggregateUlid !== undefined) {
        if (!isUlid(aggregateUlid)) {
            throw new DurableEventsError('INVALID_ULID', `durable-events: "${aggregateUlid}" in "aggregateUlid" is not a valid ULID.`);
        }

        filter.aggregateUlid = aggregateUlid;
    }

    if (until !== undefined) {
        filter.until = until;
    }

    // The library stores createdAt as toISOString(). Thus a text compare gives the order of time.
    for (const [key, value] of [['createdFrom', createdFrom], ['createdBefore', createdBefore]]) {
        if (value !== undefined) {
            const time = value instanceof Date || typeof value === 'string' ? new Date(value) : new Date(NaN);

            // A year after 9999 has another text form, thus the text compare in the event store fails for it.
            if (Number.isNaN(time.getTime()) || time.getUTCFullYear() < 0 || time.getUTCFullYear() > 9999) {
                throw usage(`replay() needs "${key}" as a Date or an ISO 8601 string from the years 0 to 9999, not ${value}.`);
            }

            filter[key] = time.toISOString();
        }
    }

    // The same time for both gives an empty range, as after equal to until does.
    if (filter.createdFrom !== undefined && filter.createdBefore !== undefined && filter.createdFrom > filter.createdBefore) {
        throw usage('replay() needs "createdFrom" at or before "createdBefore".');
    }

    return filter;
}

function matches(row, filter) {
    return (filter.types === undefined || filter.types.includes(row.type))
        && (filter.aggregateUlid === undefined || row.aggregate_ulid === filter.aggregateUlid)
        && (filter.until === undefined || row.sequence <= filter.until)
        && (filter.createdFrom === undefined || row.created_at >= filter.createdFrom)
        && (filter.createdBefore === undefined || row.created_at < filter.createdBefore);
}

/**
 * Stops the deliveries of a forgotten aggregate in this isolate, also of a batch in memory.
 */
export function markForgotten(locator, aggregateUlid) {
    forgotten.add(keyOf(locator, aggregateUlid));
}

/**
 * Waits until the deliveries and catch-ups of the aggregate in other requests end. Thus consumer.forget()
 * runs after the last event that they give. A delivery in this isolate stops at once, thus forget() does
 * not wait for it, also if a consumer of that delivery calls forget(). leases are the active lease tokens.
 * method: 'activeLeases', or 'activeLease' for an event store of version 0.3.
 */
export async function waitForDelivery(locator, aggregateUlid, leases, method = 'activeLeases') {
    const key = keyOf(locator, aggregateUlid);
    const foreign = (tokens) => tokens.some((token) => !active.get(key)?.has(token));

    for (let waited = 0; foreign(leases) && waited < FORGET_WAIT_MS; waited += FORGET_POLL_MS) {
        await scheduler.wait(FORGET_POLL_MS);
        const result = await callStore(locator, method, aggregateUlid);
        leases = Array.isArray(result) ? result : [result].filter(Boolean);
    }
}

// Gives a batch of events to each consumer in order. Returns the failure that stops the delivery, or null.
// isolated: a failed consumer does not stop the others, and the result is always null.
// The events for which isForgotten() is true do not go to the consumers.
async function runConsumers(consumers, events, failures, isForgotten, isolated = false) {
    for (const consumer of consumers) {
        const list = events.filter((event) => !isForgotten(event));

        if (list.length === 0) {
            continue;
        }

        const error = await callConsumer(consumer, list, isForgotten);

        if (error) {
            const failure = { consumer: consumer.constructor.name, ...error };
            failures.push(failure);

            if (!isolated) {
                return failure;
            }
        }
    }

    return null;
}

// Gives the events to one consumer. Returns null, or the failed event and the cause.
async function callConsumer(consumer, list, isForgotten) {
    if (typeof consumer.handleAll !== 'function') {
        for (const event of list) {
            // A consumer before this one can call forget() for this aggregate.
            if (isForgotten(event)) {
                continue;
            }

            try {
                await consumer.handle(event);
            } catch (cause) {
                return { event, events: [event], cause };
            }
        }

        return null;
    }

    let batchCause;

    try {
        // A copy for each consumer: a consumer cannot change the list of the next consumer.
        await consumer.handleAll(Object.freeze([...list]));
        return null;
    } catch (cause) {
        if (list.length === 1) {
            return { event: list[0], events: list, cause };
        }

        batchCause = cause;
    }

    // Find the event that failed: give the same events again, one event for each call. The consumer must be
    // safe to run again for the same event. If each call succeeds, the consumer has all events.
    let skipped = false;

    for (const event of list) {
        if (isForgotten(event)) {
            skipped = true;
            continue;
        }

        try {
            await consumer.handleAll(Object.freeze([event]));
        } catch (cause) {
            return { event, events: [event], cause };
        }
    }

    // forget() erased an aggregate of the batch during the call, for example in this consumer. The error of the
    // batch call can be the error of that forget(), thus it stays, as in version 0.3.
    return skipped ? { event: list[0], events: list, cause: batchCause } : null;
}

// The rows of one aggregate: with its type and ULID. The rows of replay(): with the stored type and ULID of each row.
async function rebuildRows(rows, aggregateType, aggregateUlid, aggregateTypes) {
    const events = [];

    for (const row of rows) {
        if (aggregateTypes && !aggregateTypes.includes(row.aggregate_type)) {
            throw new DurableEventsError(
                'AGGREGATE_TYPE_MISMATCH',
                `durable-events: ${aggregateUlid} belongs to ${row.aggregate_type}, not to ${aggregateType}.`,
            );
        }

        events.push(rebuild(await eventClass(row.type), row, aggregateType ?? row.aggregate_type, aggregateUlid ?? row.aggregate_ulid));
    }

    return events;
}

function replayConsumers(consumers) {
    if (consumers === undefined) {
        return config.consumers.filter((consumer) => consumer.constructor.replay !== false);
    }

    if (!Array.isArray(consumers) || consumers.length === 0) {
        throw usage('replay() needs "consumers" as an array of consumer classes.');
    }

    return consumers.map((Consumer) => {
        if (!(Consumer?.prototype instanceof EventConsumer)) {
            throw usage(`${Consumer?.name ?? Consumer} must be a class that extends EventConsumer.`);
        }

        if (Consumer.replay === false) {
            throw usage(`${Consumer.name} has static replay = false, thus replay() does not run it.`);
        }

        return config.consumers.find((consumer) => consumer.constructor === Consumer) ?? new Consumer();
    });
}

// Without consumers, a redelivery would mark the events as delivered, and no consumer would get them.
function requireConsumers(method) {
    if (config.consumers.length === 0) {
        throw usage(`${method}() needs consumers: without them, it would mark the events as delivered. Give the consumers to configure() first.`);
    }
}

// The names of configured consumers, from a list of consumer classes.
function configuredNames(method, consumers) {
    if (!Array.isArray(consumers) || consumers.length === 0) {
        throw usage(`${method}() needs "consumers" as an array of consumer classes.`);
    }

    return consumers.map((Consumer) => {
        if (!config.consumers.some((consumer) => consumer.constructor === Consumer)) {
            throw usage(`${Consumer?.name ?? Consumer} is not a consumer of configure().`);
        }

        return Consumer.name;
    });
}

// The name of a consumer: from a consumer class, or a name, for example of a consumer that you removed.
function consumerName(method, consumer) {
    if (typeof consumer === 'string' && consumer !== '') {
        return consumer;
    }

    if (consumer?.prototype instanceof EventConsumer) {
        return consumer.name;
    }

    throw usage(`${method}() needs "consumer" as a consumer class or a consumer name.`);
}

// Rebuilds the rows up to the first row that cannot load. Returns the events before that row, and its error.
async function loadRows(rows, aggregateType, aggregateUlid, aggregateTypes) {
    const events = [];

    for (const row of rows) {
        try {
            events.push(...await rebuildRows([row], aggregateType, aggregateUlid, aggregateTypes));
        } catch (error) {
            if (error.code === 'AGGREGATE_TYPE_MISMATCH') {
                throw error;
            }

            return { events, failedRow: row, error };
        }
    }

    return { events, failedRow: null, error: null };
}

function mismatchError(aggregateUlid, storedType, aggregateType) {
    return new DurableEventsError('AGGREGATE_TYPE_MISMATCH', `durable-events: ${aggregateUlid} belongs to ${storedType}, not to ${aggregateType}.`);
}

// Adds a property that loggers do not copy: they copy only the enumerable properties.
function hide(target, key, value) {
    return Object.defineProperty(target, key, { value, writable: true, configurable: true, enumerable: false });
}

// An error as the event store keeps it: a name and a message, without a stack or a payload.
function errorOf(cause, consumer = undefined) {
    const name = cause instanceof Error ? cause.name : 'Error';
    const message = cause instanceof Error ? cause.message : String(cause);

    return { name: String(name), message: consumer ? `${consumer}: ${message}` : String(message) };
}

function addActive(key, token) {
    if (!active.has(key)) {
        active.set(key, new Set());
    }

    active.get(key).add(token);
}

function removeActive(key, token) {
    const tokens = active.get(key);
    tokens?.delete(token);

    if (tokens?.size === 0) {
        active.delete(key);
    }
}

function keyOf(locator, aggregateUlid) {
    return `${locator.binding}\u0000${locator.name}\u0000${aggregateUlid}`;
}

function checkOptions(method, options, names) {
    if (options === null || typeof options !== 'object') {
        throw usage(`${method}() needs an object with the options.`);
    }

    const unknown = Object.keys(options).find((key) => !names.includes(key));

    if (unknown !== undefined) {
        throw usage(`${method}() has no option "${unknown}". The options are ${names.join(', ')}.`);
    }

    // A wrong value must not select another instance without an error.
    for (const key of ['store', 'binding']) {
        if (options[key] !== undefined && (typeof options[key] !== 'string' || options[key] === '')) {
            throw usage(`${method}() needs "${key}" as a name that is a string and not empty.`);
        }
    }
}

function usage(message) {
    return new DurableEventsError('USAGE', `durable-events: ${message}`);
}
