import { config, eventClass } from './config.js';
import { ConsumerError, DurableEventsError, hide, metaOf, mismatchError, textOf, usage } from './errors.js';
import { EventConsumer } from './event-consumer.js';
import { rebuild } from './events.js';
import { callStore } from './store.js';
import { isUlid, ulid } from './ulid.js';

// The maximum number of events in one page of replay().
const REPLAY_PAGE = 1000;

// forget() waits up to this time for a delivery in another request. A lease expires after one minute.
const FORGET_WAIT_MS = 70_000;
const FORGET_POLL_MS = 250;

// The deliveries that run in this isolate: the key of the aggregate, and a set of lease tokens.
const active = new Map();

// The aggregates that forget() erased in this isolate. A delivery or replay() in this isolate
// gives them no more events, also from a batch that it has in memory already.
const forgotten = new Set();

/**
 * Gives the events of one aggregate to the consumers, in version order, while the caller holds the
 * delivery lease. All consumers have the events up to version `delivered`. `events` are the events
 * after it that the caller has in memory. `loadError`: an event after `events` cannot load.
 * Returns the number of delivered events.
 */
export async function deliver({ locator, aggregateType, aggregateTypes, aggregateUlid, token, delivered, events, loadError = null }) {
    const key = keyOf(locator, aggregateUlid);
    const isForgotten = () => forgotten.has(key);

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

            if (batch.length > 0) {
                const failed = [];
                await runConsumers(config.consumers, batch, failed, isForgotten, true);

                if (failed.length > 0) {
                    throw stopError(batch, failed);
                }

                version = batch.at(-1).meta.version;
                count += batch.length;
            }

            // An event that cannot load stops the delivery after the events before it. The cursor stays just
            // before that event, thus listBehind() shows it as the failed event, and skip() skips it.
            if (loadError) {
                if (version > delivered) {
                    await callStore(locator, 'ack', aggregateUlid, token, version, false);
                    delivered = version;
                }

                throw loadError;
            }

            // After forget(), this ack() frees the lease, and the event store gives no more events.
            const result = await callStore(locator, 'ack', aggregateUlid, token, version, false);

            // No rows: the delivery is complete. Not owned: another call has the lease now, and it delivers the rest.
            if (!result.owned || result.rows.length === 0 || isForgotten()) {
                break;
            }

            delivered = version;
            ({ events: batch, error: loadError } = await loadRows(result.rows, locator.name, aggregateType, aggregateUlid, aggregateTypes));
        }
    } catch (error) {
        // Free the lease at once, so that the next save() or redeliver() can deliver these events again.
        // After a stop, all consumers of the round have the events before the first failed event.
        // If this call also fails, the lease expires after one minute.
        const position = Math.max(delivered, error.stopAt ?? delivered);
        const report = { error: errorOf(error instanceof ConsumerError ? error.cause : error, error.consumer) };
        await callStore(locator, 'ack', aggregateUlid, token, position, true, report).catch(() => {});
        throw error;
    } finally {
        removeActive(key, token);
    }

    return count;
}

// The error when a consumer of the round fails. Each failed consumer has the events before its own failed event.
// The other consumers have the whole batch. Thus all consumers have the events before the earliest failed event,
// and the cursor moves to just before it (stopAt).
function stopError(batch, failed) {
    const first = failed.reduce((earliest, failure) => (failure.event.meta.version < earliest.event.meta.version ? failure : earliest));
    const stopAt = first.event.meta.version - 1;
    const error = new ConsumerError({
        ...first,
        failures: failed,
        undelivered: batch.filter((event) => event.meta.version > stopAt).map(metaOf),
    });

    return hide(error, 'stopAt', stopAt);
}

/**
 * For AggregateRoot.redeliver(ulid) and redeliver(): claims the delivery lease of one aggregate and delivers
 * its stopped delivery. Returns the number of delivered events. Returns 0 if the claim fails.
 */
export async function redeliverAggregate(locator, aggregateType, aggregateUlid, aggregateTypes) {
    requireConsumers('redeliver');

    const token = ulid();
    const claim = await callStore(locator, 'claim', aggregateUlid, token, ...(aggregateTypes ? [aggregateTypes] : []));

    // The event store checks the aggregate type before the lease, thus nothing changed.
    if (claim.mismatch) {
        throw mismatchError(aggregateUlid, claim.mismatch, aggregateType);
    }

    if (!claim.claimed) {
        return 0;
    }

    let loaded;

    try {
        loaded = await loadRows(claim.rows, locator.name, aggregateType, aggregateUlid, aggregateTypes);
    } catch (error) {
        await callStore(locator, 'ack', aggregateUlid, token, claim.delivered, true, { error: errorOf(error) }).catch(() => {});
        throw error;
    }

    return deliver({
        locator,
        aggregateType,
        aggregateTypes,
        aggregateUlid,
        token,
        delivered: claim.delivered,
        events: loaded.events,
        loadError: loaded.error,
    });
}

/**
 * Delivers the stopped deliveries of one event store instance. Use it in a cron trigger.
 */
export async function redeliver(options = {}) {
    checkOptions('redeliver', options, ['store', 'binding', 'limit']);
    const { store = config.store, binding = config.binding, limit = 100 } = options;

    if (!Number.isInteger(limit) || limit < 1) {
        throw usage(`redeliver() needs "limit" as an integer of 1 or more, not ${textOf(limit)}.`);
    }

    requireConsumers('redeliver');

    const locator = { binding, name: store };
    const result = { aggregates: 0, events: 0, errors: [] };

    for (const { aggregateUlid, aggregateType } of await callStore(locator, 'undelivered', limit)) {
        try {
            result.events += await redeliverAggregate(locator, aggregateType, aggregateUlid);
            result.aggregates++;
        } catch (error) {
            result.errors.push({ aggregateUlid, error });
        }
    }

    return result;
}

/**
 * Lists the stopped deliveries, without payloads.
 */
export async function listBehind(options = {}) {
    checkOptions('listBehind', options, ['store', 'binding', 'limit', 'after']);
    const { store = config.store, binding = config.binding, limit = 50, after } = options;

    if (!Number.isInteger(limit) || limit < 1) {
        throw usage(`listBehind() needs "limit" as an integer of 1 or more, not ${textOf(limit)}.`);
    }

    // The event store lists the stopped deliveries in the order of the aggregate ULID. Thus "next" is the ULID of the last row.
    if (after !== undefined && after !== null && !isUlid(after)) {
        throw usage('listBehind() needs "after" as the "next" value of an earlier call.');
    }

    const result = await callStore({ binding, name: store }, 'listBehind', limit, after ?? null);

    return { rows: result.rows, next: result.next };
}

/**
 * Skips exactly one event, the failed event of a stopped delivery, for all consumers.
 * The version must be the version after the position.
 */
export async function skip(options = {}) {
    checkOptions('skip', options, ['store', 'binding', 'aggregateUlid', 'version']);
    const { store = config.store, binding = config.binding, aggregateUlid, version } = options;

    if (!isUlid(aggregateUlid)) {
        throw new DurableEventsError('INVALID_ULID', `durable-events: "${textOf(aggregateUlid)}" is not a valid ULID.`);
    }

    if (!Number.isInteger(version) || version < 1) {
        throw usage(`skip() needs "version" as an integer of 1 or more, not ${textOf(version)}.`);
    }

    const { next, ...result } = await callStore({ binding, name: store }, 'skip', aggregateUlid, version);

    if (next === false) {
        throw usage(`skip() skips only the event after the position ${result.position}: version ${result.position + 1}, not ${version}.`);
    }

    return result;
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
    checkOptions('replay', options, ['consumers', 'store', 'binding', 'after', 'limit']);
    const { consumers, store = config.store, binding = config.binding, after = 0, limit = Infinity } = options;

    if (!Number.isInteger(after) || after < 0) {
        throw usage(`replay() needs "after" as an integer of 0 or more, not ${textOf(after)}.`);
    }

    if (limit !== Infinity && (!Number.isInteger(limit) || limit < 1)) {
        throw usage(`replay() needs "limit" as an integer of 1 or more, not ${textOf(limit)}.`);
    }

    const instances = replayConsumers(consumers);
    const locator = { binding, name: store };
    const isForgotten = (event) => forgotten.has(keyOf(locator, event.meta.aggregateUlid));
    let sequence = after;
    let count = 0;
    let done = false;

    while (count < limit) {
        const page = await callStore(locator, 'readAll', sequence, Math.min(REPLAY_PAGE, limit - count));
        const rows = page.rows;

        if (rows.length > 0) {
            const events = await rebuildRows(rows, locator.name);
            const failures = [];
            const stop = await runConsumers(instances, events, failures, isForgotten);

            if (stop || failures.length > 0) {
                const failure = stop ?? failures[0];
                const failed = rows.find((row) => row.event_ulid === failure.event.meta.eventUlid);

                // All consumers have the events up to resumeAfter.
                throw new ConsumerError({ ...failure, failures, resumeAfter: sequence, sequence: failed.sequence });
            }

            count += rows.length;
            sequence = rows.at(-1).sequence;
        }

        // The end is a read without rows, after the consumers handled the earlier rows. Thus an event that a
        // save() stores after this read gets its live delivery after replay() wrote the earlier events.
        if (page.rows.length === 0 && page.complete) {
            done = true;
            break;
        }
    }

    return { lastSequence: sequence, events: count, done };
}

/**
 * Stops the deliveries of a forgotten aggregate in this isolate, also of a batch in memory.
 */
export function markForgotten(locator, aggregateUlid) {
    forgotten.add(keyOf(locator, aggregateUlid));
}

/**
 * Waits until the delivery of the aggregate in another request ends. Thus consumer.forget() runs after
 * the last event that it gives. A delivery in this isolate stops at once, thus forget() does not wait
 * for it, also if a consumer of that delivery calls forget(). leases are the active lease tokens.
 */
export async function waitForDelivery(locator, aggregateUlid, leases) {
    const key = keyOf(locator, aggregateUlid);
    const foreign = (tokens) => tokens.some((token) => !active.get(key)?.has(token));

    for (let waited = 0; foreign(leases) && waited < FORGET_WAIT_MS; waited += FORGET_POLL_MS) {
        await scheduler.wait(FORGET_POLL_MS);
        leases = await callStore(locator, 'activeLeases', aggregateUlid);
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
// store is the name of the event store instance. Without aggregateType and aggregateUlid, the values come from each row.
async function rebuildRows(rows, store, aggregateType = null, aggregateUlid = null, aggregateTypes = undefined) {
    const events = [];

    for (const row of rows) {
        if (aggregateTypes && !aggregateTypes.includes(row.aggregate_type)) {
            throw mismatchError(aggregateUlid, row.aggregate_type, aggregateType);
        }

        events.push(rebuild(await eventClass(row.type), row, aggregateType ?? row.aggregate_type, aggregateUlid ?? row.aggregate_ulid, store));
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
            throw usage(`${textOf(Consumer?.name ?? Consumer)} must be a class that extends EventConsumer.`);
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
        throw usage(`${method}() needs consumers: without them, it would mark the events as delivered. Give the consumers to setupDurableEvents() first.`);
    }
}

// Rebuilds the rows up to the first row that cannot load. Returns the events before that row, and its error.
async function loadRows(rows, store, aggregateType = null, aggregateUlid = null, aggregateTypes = undefined) {
    const events = [];

    for (const row of rows) {
        try {
            events.push(...await rebuildRows([row], store, aggregateType, aggregateUlid, aggregateTypes));
        } catch (error) {
            if (error.code === 'AGGREGATE_TYPE_MISMATCH') {
                throw error;
            }

            return { events, error };
        }
    }

    return { events, error: null };
}

// An error as the event store keeps it: a name and a message, without a stack or a payload.
// textOf(), not String(): a consumer can throw any value, also a symbol or an object without a prototype.
function errorOf(cause, consumer = undefined) {
    const name = cause instanceof Error ? textOf(cause.name) : 'Error';
    const message = textOf(cause instanceof Error ? cause.message : cause);

    return { name, message: consumer ? `${consumer}: ${message}` : message };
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

/**
 * Throws an error for options that are not an object, and for an unknown option, for example a typo.
 */
export function checkOptions(method, options, names) {
    if (options === null || typeof options !== 'object') {
        throw usage(`${method}() needs an object with the options.`);
    }

    const unknown = Object.keys(options).find((key) => !names.includes(key));

    if (unknown !== undefined) {
        throw usage(`${method}() has no option "${unknown}". The options are ${names.join(', ')}.`);
    }

    // A wrong value must not select another instance without an error. store is also the value of event.meta.store.
    for (const key of ['store', 'binding']) {
        if (options[key] !== undefined && (typeof options[key] !== 'string' || options[key] === '')) {
            throw usage(`${method}() needs "${key}" as a string that is not empty.`);
        }
    }
}
