import { waitUntil } from 'cloudflare:workers';
import { checkFormerNames, config, defaultStoreName, eventClass, eventName, eventStore } from './config.js';
import { ConcurrencyError, ConsumerError } from './errors.js';
import { payloadOf, rebuild, schemaVersion, seal } from './events.js';
import { isUlid, ulid } from './ulid.js';

// Cloudflare allows 2 MB for one SQLite row. Local workerd does not apply this
// limit, thus the library checks it. The rest of the row needs some room.
// (The runtime itself stops an RPC call of more than 32 MiB, before the call.)
const MAX_PAYLOAD_BYTES = 1_900_000;

const encoder = new TextEncoder();

/**
 * Base class for aggregates. Make an aggregate only with load().
 */
export class AggregateRoot {
    /**
     * The event store, if the code does not name one with store().
     * 'global': one event store for all aggregates. 'per-aggregate': one event store for each aggregate.
     */
    static defaultStore = 'global';

    /** Name of the Durable Object binding. The default comes from configure(). */
    static binding = undefined;

    // A subclass can have static formerNames: the earlier names of the class.
    // Stored events with these names load as the class. A subclass of it does not get them.

    #ulid = null;
    #storeName = null;
    #version = 0;
    #storedVersion = 0;
    #newEvents = [];
    #saving = false;
    #applying = false;

    /**
     * Loads all events of an aggregate from its default event store, and calls applyEvents() for each event.
     */
    static load(aggregateUlid) {
        return AggregateRoot.#load(this, aggregateUlid, null);
    }

    /**
     * Selects the event store by name: store(`tenant-${tenantId}`).load(ulid).
     * Use the same name for an aggregate each time.
     */
    static store(name) {
        if (typeof name !== 'string' || name === '') {
            throw new Error('durable-events: store() needs a name that is a string and not empty.');
        }

        return {
            load: (aggregateUlid) => AggregateRoot.#load(this, aggregateUlid, name),
        };
    }

    // A static private method works only on AggregateRoot itself, thus the class is a parameter.
    static async #load(AggregateClass, aggregateUlid, name) {
        if (!isUlid(aggregateUlid)) {
            throw new Error(`durable-events: "${aggregateUlid}" is not a valid ULID.`);
        }

        const aggregate = new AggregateClass();
        aggregate.#ulid = aggregateUlid;
        aggregate.#storeName = name ?? defaultStoreName(AggregateClass, aggregateUlid);

        const store = eventStore(AggregateClass, aggregate.#storeName);
        const formerNames = checkFormerNames(AggregateClass);
        let page;

        // The event store sends the events in pages, because one RPC result can have a maximum of 32 MiB.
        do {
            page = await store.load(aggregateUlid, aggregate.#version);

            for (const row of page.rows) {
                if (row.aggregate_type !== AggregateClass.name && !formerNames.includes(row.aggregate_type)) {
                    throw new Error(`durable-events: ${aggregateUlid} is a ${row.aggregate_type}, not a ${AggregateClass.name}.`);
                }

                aggregate.#apply(rebuild(await eventClass(row.type), row, AggregateClass.name, aggregateUlid));
            }
        } while (!page.complete);

        aggregate.#storedVersion = aggregate.#version;

        return aggregate;
    }

    get ulid() {
        return this.#ulid;
    }

    get version() {
        return this.#version;
    }

    /**
     * Changes the state for one event. Write this method in your aggregate.
     */
    applyEvents(event) {}

    /**
     * Adds the metadata to the event, applies it, and adds it to the new events.
     */
    recordThat(event) {
        if (this.#ulid === null) {
            throw new Error('durable-events: make an aggregate with load(), not with new.');
        }

        if (this.#applying) {
            throw new Error('durable-events: call recordThat() in a command, not in applyEvents().');
        }

        const type = eventName(event);
        const payload = JSON.stringify(payloadOf(event));

        // The event gets its own copies of the payload values. The library freezes them,
        // and your code can still change its own objects, for example the state of the aggregate.
        Object.defineProperties(event, Object.getOwnPropertyDescriptors(JSON.parse(payload)));

        seal(event, {
            eventUlid: ulid(),
            type,
            aggregateType: this.constructor.name,
            aggregateUlid: this.#ulid,
            version: this.#version + 1,
            createdAt: new Date().toISOString(),
        });

        this.#apply(event);
        this.#newEvents.push({ event, payload, schemaVersion: schemaVersion(event.constructor) });

        return this;
    }

    /**
     * Stores the new events, then calls each consumer for each new event.
     */
    async save() {
        if (this.#saving) {
            throw new Error('durable-events: save() runs already for this aggregate. Wait for it first.');
        }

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

        for (const { event, payload } of newEvents) {
            const bytes = encoder.encode(payload).length;

            if (bytes > MAX_PAYLOAD_BYTES) {
                throw new Error(`durable-events: the payload of ${event.meta.type} has ${bytes} bytes. The maximum is ${MAX_PAYLOAD_BYTES}.`);
            }

            // Makes sure that load() can find the class of each event later.
            if (await eventClass(event.meta.type) !== event.constructor) {
                throw new Error(`durable-events: ${event.meta.type} is not the event class from the events folder.`);
            }
        }

        const append = () => eventStore(this.constructor, this.#storeName).append(
            this.constructor.name,
            this.#ulid,
            this.#storedVersion,
            newEvents.map(({ event, payload, schemaVersion }) => ({
                eventUlid: event.meta.eventUlid,
                version: event.meta.version,
                type: event.meta.type,
                schemaVersion,
                payload,
                createdAt: event.meta.createdAt,
            })),
        );

        let result;

        try {
            result = await append();
        } catch (error) {
            // For example "Durable Object reset because its code was updated." The events can be stored
            // already, but append() with the same events is safe to call again.
            if (!(error.retryable || error.durableObjectReset) || error.overloaded) {
                throw error;
            }

            result = await append();
        }

        if (!result.stored) {
            throw new ConcurrencyError(
                `durable-events: ${this.constructor.name} ${this.#ulid} has version ${result.lastVersion} in the event store, `
                    + `not ${this.#storedVersion}. Load the aggregate again.`,
            );
        }

        this.#newEvents = this.#newEvents.slice(newEvents.length);
        this.#storedVersion = newEvents.at(-1).event.meta.version;

        for (const { event } of newEvents) {
            for (const consumer of config.consumers) {
                try {
                    await consumer.handle(event);
                } catch (cause) {
                    throw new ConsumerError(consumer.constructor.name, event, cause);
                }
            }
        }

        return this;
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
            throw new Error(`durable-events: ${this.constructor.name}.applyEvents() must be sync.`);
        }

        this.#version = event.meta.version;
    }
}
