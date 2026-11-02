import { config, eventClass, eventName, eventStore } from './config.js';
import { ConcurrencyError, ConsumerError } from './errors.js';
import { payloadOf, rebuild, seal } from './events.js';
import { isUlid, ulid } from './ulid.js';

// Cloudflare limits: 2 MB for one SQLite row, and 32 MiB for one RPC call.
// The limits here leave room for the other columns and fields.
const MAX_PAYLOAD_BYTES = 1_900_000;
const MAX_BATCH_BYTES = 30 * 1024 * 1024;

const encoder = new TextEncoder();

/**
 * Base class for aggregates. Make an aggregate only with load().
 */
export class AggregateRoot {
    /** 'global': one event store for all aggregates. 'per-aggregate': one event store for each aggregate. */
    static store = 'global';

    /** Name of the Durable Object binding. The default comes from configure(). */
    static binding = undefined;

    #ulid = null;
    #version = 0;
    #storedVersion = 0;
    #newEvents = [];

    /**
     * Loads all events of an aggregate, and calls applyEvents() for each event.
     */
    static async load(aggregateUlid) {
        if (!isUlid(aggregateUlid)) {
            throw new Error(`durable-events: "${aggregateUlid}" is not a valid ULID.`);
        }

        const aggregate = new this();
        aggregate.#ulid = aggregateUlid;

        const rows = await eventStore(this, aggregateUlid).load(aggregateUlid);

        for (const row of rows) {
            if (row.aggregate_type !== this.name) {
                throw new Error(`durable-events: ${aggregateUlid} is a ${row.aggregate_type}, not a ${this.name}.`);
            }

            aggregate.#apply(rebuild(await eventClass(row.type), row, aggregateUlid));
        }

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

        const type = eventName(event);
        const payload = JSON.stringify(payloadOf(event));

        seal(event, {
            eventUlid: ulid(),
            type,
            aggregateType: this.constructor.name,
            aggregateUlid: this.#ulid,
            version: this.#version + 1,
            createdAt: new Date().toISOString(),
        });

        this.#apply(event);
        this.#newEvents.push({ event, payload });

        return this;
    }

    /**
     * Stores the new events, then calls each consumer for each new event.
     */
    async save() {
        if (this.#newEvents.length === 0) {
            return this;
        }

        let batchBytes = 0;

        for (const { event, payload } of this.#newEvents) {
            const bytes = encoder.encode(payload).length;
            batchBytes += bytes;

            if (bytes > MAX_PAYLOAD_BYTES) {
                throw new Error(`durable-events: the payload of ${event.meta.type} has ${bytes} bytes. The maximum is ${MAX_PAYLOAD_BYTES}.`);
            }

            // Makes sure that load() can find the class of each event later.
            if (await eventClass(event.meta.type) !== event.constructor) {
                throw new Error(`durable-events: ${event.meta.type} is not the event class from the events folder.`);
            }
        }

        if (batchBytes > MAX_BATCH_BYTES) {
            throw new Error(`durable-events: the new events have ${batchBytes} bytes. The maximum for one save() is ${MAX_BATCH_BYTES}.`);
        }

        const result = await eventStore(this.constructor, this.#ulid).append(
            this.constructor.name,
            this.#ulid,
            this.#storedVersion,
            this.#newEvents.map(({ event, payload }) => ({
                eventUlid: event.meta.eventUlid,
                version: event.meta.version,
                type: event.meta.type,
                payload,
                createdAt: event.meta.createdAt,
            })),
        );

        if (!result.stored) {
            throw new ConcurrencyError(
                `durable-events: ${this.constructor.name} ${this.#ulid} has version ${result.lastVersion} in the event store, `
                    + `not ${this.#storedVersion}. Load the aggregate again.`,
            );
        }

        const storedEvents = this.#newEvents.map(({ event }) => event);
        this.#newEvents = [];
        this.#storedVersion = this.#version;

        for (const event of storedEvents) {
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
        const result = this.applyEvents(event);

        if (typeof result?.then === 'function') {
            throw new Error(`durable-events: ${this.constructor.name}.applyEvents() must be sync.`);
        }

        this.#version = event.meta.version;
    }
}
