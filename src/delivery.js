import { config, eventClass } from './config.js';
import { ConsumerError, DurableEventsError, metaOf } from './errors.js';
import { EventConsumer } from './event-consumer.js';
import { rebuild } from './events.js';
import { callStore } from './store.js';
import { ulid } from './ulid.js';

// The maximum number of events in one page of replay().
const REPLAY_PAGE = 1000;

// forget() waits up to this time for a delivery in another request. A lease expires after one minute.
const FORGET_WAIT_MS = 70_000;
const FORGET_POLL_MS = 250;

// The deliveries that run in this isolate: the key of the aggregate, and the lease token.
const active = new Map();

// The aggregates that forget() erased in this isolate. A delivery or replay() in this isolate
// gives them no more events, also from a batch that it has in memory already.
const forgotten = new Set();

/**
 * Gives the events of one aggregate to the consumers, in version order, while the caller holds the
 * delivery lease. All consumers have the events up to version `delivered`. `events` are the events
 * after it that the caller has in memory. Returns the number of delivered events.
 */
export async function deliver({ locator, aggregateType, aggregateTypes, aggregateUlid, token, delivered, events }) {
    const key = keyOf(locator, aggregateUlid);
    const isForgotten = () => forgotten.has(key);
    const failures = [];
    let count = 0;
    let batch = events.filter((event) => event.meta.version > delivered);

    // Other calls stored events before these events, and nobody delivered them yet.
    // The event store sends them first, in pages.
    if (batch.length > 0 && batch[0].meta.version !== delivered + 1) {
        batch = [];
    }

    active.set(key, token);

    try {
        while (true) {
            let version = delivered;

            if (batch.length > 0) {
                const stop = await runConsumers(config.consumers, batch, failures, isForgotten);

                if (stop) {
                    // Nothing of this batch counts as delivered. The next delivery gives all of it again.
                    throw new ConsumerError({ ...stop, failures, undelivered: batch.map(metaOf) });
                }

                version = batch.at(-1).meta.version;
                count += batch.length;
            }

            // After forget(), this ack() frees the lease, and the event store gives no more events.
            const result = await callStore(locator, 'ack', aggregateUlid, token, version);

            // No rows: the delivery is complete. Not owned: another call has the lease now, and it delivers the rest.
            if (!result.owned || result.rows.length === 0 || isForgotten()) {
                break;
            }

            delivered = version;
            batch = await rebuildRows(result.rows, locator.name, aggregateType, aggregateUlid, aggregateTypes);
        }
    } catch (error) {
        // Free the lease at once, so that the next save() or redeliver() can deliver these events again.
        // If this call also fails, the lease expires after one minute.
        await callStore(locator, 'ack', aggregateUlid, token, delivered, true).catch(() => {});
        throw error;
    } finally {
        if (active.get(key) === token) {
            active.delete(key);
        }
    }

    if (failures.length > 0 && !isForgotten()) {
        // Only independent consumers failed. All other consumers got the events.
        throw new ConsumerError({ ...failures[0], failures });
    }

    return count;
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

    if (failures.length > 0) {
        throw new ConsumerError({ ...failures[0], failures });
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

    const token = ulid();
    const claim = await callStore(locator, 'claim', aggregateUlid, token);

    if (!claim.claimed) {
        return 0;
    }

    let events;

    try {
        events = await rebuildRows(claim.rows, locator.name, aggregateType, aggregateUlid, aggregateTypes);
    } catch (error) {
        await callStore(locator, 'ack', aggregateUlid, token, claim.delivered, true).catch(() => {});
        throw error;
    }

    return deliver({ locator, aggregateType, aggregateTypes, aggregateUlid, token, delivered: claim.delivered, events });
}

/**
 * Delivers the events that not all consumers got, for the aggregates of one event store instance.
 * Use it in a cron trigger. An aggregate with a consumer error does not stop the other aggregates.
 */
export async function redeliver(options = {}) {
    checkOptions('redeliver', options, ['store', 'binding', 'limit']);
    const { store = 'global', binding = config.binding, limit = 100 } = options;

    if (!Number.isInteger(limit) || limit < 1) {
        throw usage(`redeliver() needs "limit" as an integer of 1 or more, not ${limit}.`);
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
 * Gives the stored events of one event store instance to consumers again, in the order of storage.
 * Use it to make a read model again, or to start a new consumer. The consumers must be safe to run
 * again for the same event. Returns the last sequence number, for the next call with `after`.
 */
export async function replay(options = {}) {
    checkOptions('replay', options, ['consumers', 'store', 'binding', 'after', 'limit']);
    const { consumers, store = 'global', binding = config.binding, after = 0, limit = Infinity } = options;

    if (!Number.isInteger(after) || after < 0) {
        throw usage(`replay() needs "after" as an integer of 0 or more, not ${after}.`);
    }

    if (limit !== Infinity && (!Number.isInteger(limit) || limit < 1)) {
        throw usage(`replay() needs "limit" as an integer of 1 or more, not ${limit}.`);
    }

    const instances = replayConsumers(consumers);
    const locator = { binding, name: store };
    let sequence = after;
    let count = 0;

    while (count < limit) {
        const page = await callStore(locator, 'readAll', sequence, Math.min(REPLAY_PAGE, limit - count));

        if (page.rows.length === 0) {
            break;
        }

        const events = await rebuildRows(page.rows, locator.name);
        const failures = [];
        const stop = await runConsumers(instances, events, failures, (event) => forgotten.has(keyOf(locator, event.meta.aggregateUlid)));

        if (stop || failures.length > 0) {
            // All consumers have the events up to resumeAfter.
            throw new ConsumerError({ ...(stop ?? failures[0]), failures, resumeAfter: sequence });
        }

        sequence = page.rows.at(-1).sequence;
        count += page.rows.length;

        if (page.complete) {
            break;
        }
    }

    return { lastSequence: sequence, events: count };
}

/**
 * Stops the deliveries of a forgotten aggregate in this isolate, also of a batch in memory.
 */
export function markForgotten(locator, aggregateUlid) {
    forgotten.add(keyOf(locator, aggregateUlid));
}

/**
 * Waits until a delivery of the aggregate in another request ends. Thus consumer.forget() runs after
 * the last event that this delivery gives. A delivery in this isolate stops at once, thus forget() does
 * not wait for it, also if a consumer of that delivery calls forget().
 */
export async function waitForDelivery(locator, aggregateUlid, lease) {
    const key = keyOf(locator, aggregateUlid);

    for (let waited = 0; lease && lease !== active.get(key) && waited < FORGET_WAIT_MS; waited += FORGET_POLL_MS) {
        await scheduler.wait(FORGET_POLL_MS);
        lease = await callStore(locator, 'activeLease', aggregateUlid);
    }
}

// Gives a batch of events to each consumer in order. Returns the failure that stops the delivery, or null.
// The events for which isForgotten() is true do not go to the consumers.
async function runConsumers(consumers, events, failures, isForgotten) {
    for (const consumer of consumers) {
        // An independent consumer that failed in this delivery gets no more events. Thus it keeps its own order.
        if (failures.some((failure) => failure.instance === consumer)) {
            continue;
        }

        const list = events.filter((event) => !isForgotten(event));

        if (list.length === 0) {
            continue;
        }

        const batch = typeof consumer.handleAll === 'function';
        let current = list[0];

        try {
            if (batch) {
                // A copy for each consumer: a consumer cannot change the list of the next consumer.
                await consumer.handleAll(Object.freeze([...list]));
            } else {
                for (const event of list) {
                    // A consumer before this one can call forget() for this aggregate.
                    if (isForgotten(event)) {
                        continue;
                    }

                    current = event;
                    await consumer.handle(event);
                }
            }
        } catch (cause) {
            const failure = { consumer: consumer.constructor.name, event: current, events: batch ? list : [current], cause, instance: consumer };
            failures.push(failure);

            if (!consumer.constructor.independent) {
                return failure;
            }
        }
    }

    return null;
}

// The rows of one aggregate: with its type and ULID. The rows of replay(): with the stored type and ULID of each row.
// store is the name of the event store instance. Without aggregateType and aggregateUlid, the values come from each row.
async function rebuildRows(rows, store, aggregateType = null, aggregateUlid = null, aggregateTypes = undefined) {
    const events = [];

    for (const row of rows) {
        if (aggregateTypes && !aggregateTypes.includes(row.aggregate_type)) {
            throw new DurableEventsError(
                'AGGREGATE_TYPE_MISMATCH',
                `durable-events: ${aggregateUlid} belongs to ${row.aggregate_type}, not to ${aggregateType}.`,
            );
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
        throw usage(`${method}() needs consumers: without them, it would mark the events as delivered. Give the consumers to setupDurableEvents() first.`);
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
}

function usage(message) {
    return new DurableEventsError('USAGE', `durable-events: ${message}`);
}
