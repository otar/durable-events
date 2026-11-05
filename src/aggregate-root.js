import { waitUntil } from 'cloudflare:workers';
import { checkFormerNames, config, defaultStoreName, eventClass, eventName } from './config.js';
import { catchUp, deliver, deliverWithoutLease, markForgotten, redeliverAll, waitForDelivery } from './delivery.js';
import { ConcurrencyError, ConsumerError, DurableEventsError } from './errors.js';
import { checkPayloadSize, makeEvent, payloadOf, rebuild, schemaVersion } from './events.js';
import { callStore } from './store.js';
import { isUlid, ulid } from './ulid.js';

// Members of the library. A field of an aggregate with one of these names hides the member.
const RESERVED = ['ulid', 'version', 'unsavedEvents', 'recordThat', 'save'];

// The event objects that recordThat() got. You can record each event object only one time.
const recorded = new WeakSet();

/**
 * Base class for aggregates. Make an aggregate only with load() or start().
 */
export class AggregateRoot {
    /**
     * The name of one event store instance for all aggregates of this class. Without it, the class uses the
     * store of configure(). null: each call needs store(name).
     */
    static storeName = undefined;

    /** Name of the Durable Object binding. The default comes from configure(). */
    static binding = undefined;

    // A subclass can have static formerNames: the earlier names of the class.
    // Stored events with these names load as the class. A subclass of it does not get them.

    #ulid = null;
    #storeName = null;
    #token = null;
    #version = 0;
    #storedVersion = 0;
    #newEvents = [];
    #saving = false;
    #applying = false;
    #broken = null;
    #fromHistory = false;

    /**
     * Loads all events of an aggregate from its default event store, and calls applyEvents() for each event.
     * For an unknown ULID, it returns an empty aggregate.
     */
    static load(aggregateUlid) {
        return AggregateRoot.#load(this, aggregateUlid, null);
    }

    /**
     * Returns a new, empty aggregate, without a call to the event store. If the ULID has events already,
     * save() throws a ConcurrencyError.
     */
    static start(aggregateUlid = ulid()) {
        return AggregateRoot.#make(this, aggregateUlid, null);
    }

    /**
     * For tests: returns an aggregate with the given events applied, without the event store.
     * The aggregate cannot save. Use unsavedEvents to see what a command records.
     */
    static fromHistory(aggregateUlid, events) {
        // An aggregate from fromHistory() cannot save, thus it needs no event store instance.
        const aggregate = AggregateRoot.#make(this, aggregateUlid, null, false);

        if (!Array.isArray(events)) {
            throw usage('fromHistory() needs an array of event objects.');
        }

        aggregate.#fromHistory = true;

        for (const event of events) {
            aggregate.#record(event, false);
        }

        aggregate.#newEvents = [];
        aggregate.#storedVersion = aggregate.#version;

        return aggregate;
    }

    /**
     * Erases the payloads of all events of an aggregate, and calls forget() of each consumer.
     * After this, load() and save() of the aggregate throw an error. Returns the number of erased events.
     */
    static forget(aggregateUlid) {
        return AggregateRoot.#forget(this, aggregateUlid, null);
    }

    /**
     * Delivers the events of an aggregate that not all consumers got, for example after a consumer error:
     * the stopped delivery, then the catch-up of each consumer that is behind. Returns the number of delivered events.
     */
    static redeliver(aggregateUlid) {
        return AggregateRoot.#redeliver(this, aggregateUlid, null);
    }

    /**
     * Selects the event store by name: store(`tenant-${tenantId}`).load(ulid).
     * Use the same name for an aggregate each time.
     */
    static store(name) {
        checkClass(this);

        if (typeof name !== 'string' || name === '') {
            throw usage('store() needs a name that is a string and not empty.');
        }

        return Object.freeze({
            load: (aggregateUlid) => AggregateRoot.#load(this, aggregateUlid, name),
            start: (aggregateUlid = ulid()) => AggregateRoot.#make(this, aggregateUlid, name),
            forget: (aggregateUlid) => AggregateRoot.#forget(this, aggregateUlid, name),
            redeliver: (aggregateUlid) => AggregateRoot.#redeliver(this, aggregateUlid, name),
        });
    }

    // A static private method works only on AggregateRoot itself, thus the class is a parameter.
    static #make(AggregateClass, aggregateUlid, name, needsStore = true) {
        checkClass(AggregateClass);

        if (!isUlid(aggregateUlid)) {
            throw new DurableEventsError('INVALID_ULID', `durable-events: "${aggregateUlid}" is not a valid ULID.`);
        }

        const aggregate = new AggregateClass();
        const reserved = RESERVED.find((member) => Object.hasOwn(aggregate, member));

        if (reserved !== undefined) {
            throw usage(`${AggregateClass.name} has its own "${reserved}". The library uses this name. Give the field another name.`);
        }

        aggregate.#ulid = aggregateUlid;
        aggregate.#storeName = name ?? (needsStore ? defaultStoreName(AggregateClass) : null);

        // The delivery lease of the aggregate belongs to this token. A second save() of this object,
        // for example after a lost response, gets the lease again.
        aggregate.#token = ulid();

        return aggregate;
    }

    static async #load(AggregateClass, aggregateUlid, name) {
        const aggregate = AggregateRoot.#make(AggregateClass, aggregateUlid, name);
        const formerNames = checkFormerNames(AggregateClass);
        const locator = aggregate.#locator();
        let page;

        // The event store sends the events in pages, because one RPC result can have a maximum of 32 MiB.
        do {
            page = await callStore(locator, 'load', aggregateUlid, aggregate.#version);

            if (page.forgotten) {
                throw forgotten(AggregateClass.name, aggregateUlid);
            }

            for (const row of page.rows) {
                if (row.aggregate_type !== AggregateClass.name && !formerNames.includes(row.aggregate_type)) {
                    throw new DurableEventsError(
                        'AGGREGATE_TYPE_MISMATCH',
                        `durable-events: ${aggregateUlid} belongs to ${row.aggregate_type}, not to ${AggregateClass.name}.`,
                    );
                }

                // The event store sends each version one time, in order. A gap means lost rows.
                if (row.version !== aggregate.#version + 1) {
                    throw usage(`the stored events of ${aggregateUlid} have a gap: version ${row.version} comes after version ${aggregate.#version}.`);
                }

                aggregate.#applyStored(rebuild(await eventClass(row.type), row, AggregateClass.name, aggregateUlid));
            }
        } while (!page.complete);

        aggregate.#storedVersion = aggregate.#version;

        return aggregate;
    }

    static async #forget(AggregateClass, aggregateUlid, name) {
        const aggregate = AggregateRoot.#make(AggregateClass, aggregateUlid, name);
        const locator = aggregate.#locator();
        const result = await callStore(locator, 'forget', aggregateUlid, aggregateTypes(AggregateClass));

        if (!result.forgotten) {
            throw new DurableEventsError(
                'AGGREGATE_TYPE_MISMATCH',
                `durable-events: ${aggregateUlid} belongs to ${result.aggregateType}, not to ${AggregateClass.name}.`,
            );
        }

        // A delivery that runs now must not give an event to a consumer after its forget().
        // An event store of version 0.3 has only activeLease.
        markForgotten(locator, aggregateUlid);

        if (Array.isArray(result.activeLeases)) {
            await waitForDelivery(locator, aggregateUlid, result.activeLeases);
        } else {
            await waitForDelivery(locator, aggregateUlid, [result.activeLease].filter(Boolean), 'activeLease');
        }

        const failures = [];

        for (const consumer of config.consumers) {
            try {
                await consumer.forget(aggregateUlid, AggregateClass.name);
            } catch (cause) {
                failures.push({ consumer: consumer.constructor.name, cause });
            }
        }

        if (failures.length > 0) {
            throw new ConsumerError({ ...failures[0], aggregateUlid, failures });
        }

        return result.events;
    }

    static async #redeliver(AggregateClass, aggregateUlid, name) {
        const aggregate = AggregateRoot.#make(AggregateClass, aggregateUlid, name);

        return redeliverAll(aggregate.#locator(), AggregateClass.name, aggregateUlid, aggregateTypes(AggregateClass));
    }

    get ulid() {
        return this.#ulid;
    }

    get version() {
        return this.#version;
    }

    /**
     * The events that recordThat() added and save() did not store yet.
     */
    get unsavedEvents() {
        return Object.freeze(this.#newEvents.map(({ event }) => event));
    }

    /**
     * Changes the state for one event. Write this method in your aggregate.
     */
    applyEvents(event) {}

    /**
     * Adds the metadata to a copy of the event, applies the copy, and adds it to the new events.
     * The event object of your code does not change.
     */
    recordThat(event) {
        if (this.#ulid === null) {
            throw usage('make an aggregate with load() or start(), not with new.');
        }

        if (this.#applying) {
            throw usage('call recordThat() in a command, not in applyEvents().');
        }

        this.#checkState();

        return this.#record(event, true);
    }

    /**
     * Stores the new events, then gives the events to the consumers.
     */
    async save() {
        if (this.#fromHistory) {
            throw usage('an aggregate from fromHistory() cannot save. Use fromHistory() only in tests.');
        }

        if (this.#saving) {
            throw usage('save() runs already for this aggregate. Wait for it first.');
        }

        this.#checkState();
        this.#saving = true;

        try {
            const saving = this.#save();

            // If the client disconnects, the runtime can cancel the request after the events are stored.
            // waitUntil() gives the consumers up to 30 seconds more.
            waitUntil(saving.catch(() => {}));

            return await saving;
        } finally {
            this.#saving = false;
        }
    }

    async #save() {
        // A copy: recordThat() can add events while the event store call runs.
        const newEvents = this.#newEvents.slice();

        if (newEvents.length === 0) {
            return this;
        }

        // Makes sure that load() can find the class of each event later. Without a Vite glob, this needs an import.
        for (const { event } of newEvents) {
            const StoredClass = await eventClass(event.meta.type).catch((cause) => {
                // An error in the code, not an event from newer code.
                throw cause.code === 'UNKNOWN_EVENT' ? usage(`${event.meta.type} is not an event class from the events folder.`, { cause }) : cause;
            });

            if (StoredClass !== event.constructor) {
                throw usage(`${event.meta.type} is not the event class from the events folder.`);
            }
        }

        const locator = this.#locator();
        const expectedVersion = this.#storedVersion;

        // Without consumers there is nothing to deliver, thus no lease and no delivery call.
        const leased = config.consumers.length > 0;

        const result = await callStore(
            locator,
            'append',
            this.constructor.name,
            this.#ulid,
            expectedVersion,
            newEvents.map(({ event, json, schemaVersion }) => ({
                eventUlid: event.meta.eventUlid,
                version: event.meta.version,
                type: event.meta.type,
                schemaVersion,
                payload: json,
                createdAt: event.meta.createdAt,
            })),
            leased ? { token: this.#token } : undefined,
        );

        if (result.forgotten) {
            throw forgotten(this.constructor.name, this.#ulid);
        }

        if (!result.stored) {
            // A retry after a lost response can find the first events of the batch stored already.
            const storedEvents = newEvents.slice(0, result.storedCount ?? 0).map(({ event }) => event);

            if (storedEvents.length > 0) {
                this.#newEvents = this.#newEvents.slice(storedEvents.length);
                this.#storedVersion = storedEvents.at(-1).meta.version;
            }

            throw new ConcurrencyError({
                aggregateType: this.constructor.name,
                aggregateUlid: this.#ulid,
                expectedVersion,
                actualVersion: result.lastVersion,
                storedEvents,
            });
        }

        this.#newEvents = this.#newEvents.slice(newEvents.length);
        this.#storedVersion = newEvents.at(-1).event.meta.version;

        const events = newEvents.map(({ event }) => event);

        if (result.delivery) {
            let due;

            try {
                ({ due } = await deliver({
                    locator,
                    aggregateType: this.constructor.name,
                    aggregateTypes: aggregateTypes(this.constructor),
                    aggregateUlid: this.#ulid,
                    token: this.#token,
                    delivered: result.delivery.delivered,
                    events,
                    behind: result.behind,
                }));
            } catch (error) {
                // A consumer error of this delivery does not stop the catch-ups of the other consumers.
                if (error.due?.length > 0) {
                    waitUntil(this.#catchUp(locator, error.due));
                }

                throw error;
            }

            // The consumers that are behind for this aggregate, after their wait: their catch-up runs after
            // the response, one consumer after the other. An error stays in the event store for the next try.
            if (due.length > 0) {
                waitUntil(this.#catchUp(locator, due));
            }
        } else if (leased && !('delivery' in result)) {
            // An event store of version 0.2 sends no delivery field, because it has no lease.
            // This occurs during a deployment, when the Durable Object still runs the old code.
            await deliverWithoutLease(events);
        }

        // delivery: null. Another call holds the lease of this aggregate. It also delivers these events.
        return this;
    }

    async #catchUp(locator, names) {
        for (const name of names) {
            await catchUp(locator, this.constructor.name, this.#ulid, name, { aggregateTypes: aggregateTypes(this.constructor) }).catch(() => {});
        }
    }

    #record(event, remember) {
        if (event === null || typeof event !== 'object') {
            throw usage('recordThat() needs an event object.');
        }

        const type = eventName(event);

        if (recorded.has(event)) {
            throw usage(`this ${type} object is recorded already. Make a new event object for each recordThat().`);
        }

        const { payload, json } = payloadOf(event, type);
        checkPayloadSize(type, json);

        // Apply what the event store keeps: the aggregate and the consumers get a copy of the payload,
        // and load() gives the same values later.
        const copy = makeEvent(Object.getPrototypeOf(event), payload, {
            eventUlid: ulid(),
            type,
            aggregateType: this.constructor.name,
            aggregateUlid: this.#ulid,
            version: this.#version + 1,
            createdAt: new Date().toISOString(),
        });

        // Before the state changes: after #apply(), nothing may throw.
        const version = schemaVersion(copy.constructor);

        try {
            this.#apply(copy);
        } catch (error) {
            // The state can have a part of the change, and load() does not make such a state.
            this.#broken = error;
            throw error;
        }

        if (remember) {
            recorded.add(event);
        }

        this.#newEvents.push({ event: copy, json, schemaVersion: version });

        return this;
    }

    #applyStored(event) {
        try {
            this.#apply(event);
        } catch (cause) {
            throw usage(
                `${this.constructor.name}.applyEvents() failed for event ${event.meta.eventUlid} (${event.meta.type}, version ${event.meta.version}).`,
                { cause },
            );
        }
    }

    #apply(event) {
        let result;
        this.#applying = true;

        try {
            result = this.applyEvents(event);
        } finally {
            this.#applying = false;
        }

        if (typeof result?.then === 'function') {
            // The promise is not used. Without a handler, its rejection would be unhandled.
            Promise.resolve(result).catch(() => {});
            throw usage(`${this.constructor.name}.applyEvents() must be sync.`);
        }

        this.#version = event.meta.version;
    }

    #checkState() {
        if (this.#broken) {
            throw usage(
                `applyEvents() of ${this.constructor.name} failed, thus the state of this object is not correct. Load the aggregate again.`,
                { cause: this.#broken },
            );
        }
    }

    #locator() {
        return { binding: this.constructor.binding ?? config.binding, name: this.#storeName };
    }
}

function checkClass(AggregateClass) {
    if (typeof AggregateClass !== 'function' || !(AggregateClass.prototype instanceof AggregateRoot)) {
        throw usage(
            'call this method on your aggregate class, for example UserAggregateRoot.load(ulid). '
                + 'A method that you give to map() loses its class: write (ulid) => UserAggregateRoot.load(ulid).',
        );
    }

    if (AggregateClass.name === '' || AggregateClass.name === 'default') {
        throw usage('an aggregate class needs a name, because the name is the aggregate type in the event store. '
            + 'Write, for example, export default class UserAggregateRoot extends AggregateRoot.');
    }

    // Version 0.1 had the field "static store". In version 0.2, store() is a method, and the field hides it.
    if (typeof AggregateClass.store !== 'function') {
        throw usage(`${AggregateClass.name}.store is not the store() method. Remove the field "static store". `
            + 'For one instance for each aggregate, set static storeName = null and use store(ulid). For one instance for the class, use static storeName.');
    }

    // The 'per-aggregate' mode is removed. A class with the field must not read the default instance without an error.
    if (AggregateClass.defaultStore !== undefined) {
        throw usage(`${AggregateClass.name} has static defaultStore, but the library does not have this field any more. `
            + "Remove it. For 'global', nothing else changes. For 'per-aggregate', set static storeName = null and use store(ulid).");
    }
}

// The stored aggregate types that belong to a class: its name and its former names.
function aggregateTypes(AggregateClass) {
    return [AggregateClass.name, ...checkFormerNames(AggregateClass)];
}

function forgotten(aggregateType, aggregateUlid) {
    return new DurableEventsError('AGGREGATE_FORGOTTEN', `durable-events: ${aggregateType} ${aggregateUlid} is forgotten.`);
}

function usage(message, options) {
    return new DurableEventsError('USAGE', `durable-events: ${message}`, options);
}
