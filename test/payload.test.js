import { runInDurableObject } from 'cloudflare:test';
import { env } from 'cloudflare:workers';
import { beforeEach, describe, expect, it } from 'vitest';
import { AggregateRoot, DurableEventsError, EventConsumer, setupDurableEvents, ulid } from '../src/index.js';
import { storedEvent } from './helpers.js';

// The events and the consumer of this file. The payload of Payload is whatever the test gives it.
class Payload {
    constructor(fields) {
        Object.assign(this, fields);
    }
}

class Greeted {
    constructor(first, last) {
        this.first = first;
        this.last = last;
    }

    // Not a part of the payload: it reads only payload properties.
    get full() {
        return `${this.first} ${this.last}`;
    }
}

// Upcasters that break the rules of the library.
class AsyncUpcasted {
    static upcasters = [async () => {
        throw new Error('Rejected on purpose.');
    }];
}

class MetaUpcasted {
    static upcasters = [(payload) => ({ ...payload, meta: 1 })];
}

class ConstructorUpcasted {
    static upcasters = [(payload) => JSON.parse('{"constructor": 1}')];
}

const events = {
    './events/Payload.js': Payload,
    './events/Greeted.js': Greeted,
    './events/AsyncUpcasted.js': AsyncUpcasted,
    './events/MetaUpcasted.js': MetaUpcasted,
    './events/ConstructorUpcasted.js': ConstructorUpcasted,
};

const received = [];

class Recorder extends EventConsumer {
    handle(event) {
        received.push(event);
    }
}

class PayloadAggregateRoot extends AggregateRoot {
    static defaultStore = 'per-aggregate';

    history = [];

    record(event) {
        return this.recordThat(event);
    }

    applyEvents(event) {
        this.history.push(event);
    }
}

beforeEach(() => {
    setupDurableEvents({ events, consumers: [Recorder] });
    received.length = 0;
});

// Records an event, saves it, and returns the copy of the aggregate, the copy of the consumer, and the loaded event.
async function roundTrip(event) {
    const aggregate = PayloadAggregateRoot.start();
    aggregate.record(event);
    const [recorded] = aggregate.unsavedEvents;
    await aggregate.save();

    const loaded = (await PayloadAggregateRoot.load(aggregate.ulid)).history[0];

    return { recorded, delivered: received[0], loaded };
}

const record = (event) => PayloadAggregateRoot.start().record(event);

describe('Payload of a recorded event', () => {
    it('rejects the property names constructor and meta', () => {
        let error;

        try {
            record(new Payload({ constructor: 1 }));
        } catch (caught) {
            error = caught;
        }

        expect(error).toBeInstanceOf(DurableEventsError);
        expect(error.code).toBe('USAGE');
        expect(error.message).toContain('"constructor" property');

        expect(() => record(new Payload({ meta: 1 }))).toThrow('"meta" property');
    });

    it('reports a circular payload as an error of the library', () => {
        const circular = {};
        circular.self = circular;

        let error;

        try {
            record(new Payload({ circular }));
        } catch (caught) {
            error = caught;
        }

        expect(error).toBeInstanceOf(DurableEventsError);
        expect(error.code).toBe('USAGE');
        expect(error.message).toContain('is circular or nested too deeply');
    });

    it('never throws a bare RangeError for a very deep payload', () => {
        let deep = {};

        for (let level = 0; level < 10_000; level++) {
            deep = { deep };
        }

        try {
            record(new Payload({ deep }));
        } catch (error) {
            expect(error).toBeInstanceOf(DurableEventsError);
            expect(error.message).toContain('is circular or nested too deeply');
        }
    });

    it('changes -0 to 0, as load() does', async () => {
        const { recorded, delivered, loaded } = await roundTrip(new Payload({ zero: -0, list: [-0], nested: { zero: -0 } }));

        for (const event of [recorded, delivered, loaded]) {
            expect(Object.is(event.zero, 0)).toBe(true);
            expect(Object.is(event.list[0], 0)).toBe(true);
            expect(Object.is(event.nested.zero, 0)).toBe(true);
        }
    });

    it('keeps a "__proto__" key of a nested value as a plain property', async () => {
        const nested = JSON.parse('{"__proto__": 1}');
        const { recorded, loaded } = await roundTrip(new Payload({ nested }));

        for (const event of [recorded, loaded]) {
            expect(Object.hasOwn(event.nested, '__proto__')).toBe(true);
            expect(Object.getOwnPropertyDescriptor(event.nested, '__proto__').value).toBe(1);
            expect(Object.getPrototypeOf(event.nested)).toBe(Object.prototype);
        }

        expect(Object.getPrototypeOf(nested)).toBe(Object.prototype);
    });

    it('accepts a nested object without a prototype, and loads it as a plain object', async () => {
        const nested = Object.create(null);
        nested.a = 1;

        const { recorded, loaded } = await roundTrip(new Payload({ nested }));
        expect(recorded.nested).toEqual({ a: 1 });
        expect(Object.getPrototypeOf(loaded.nested)).toBe(Object.prototype);
        expect(loaded.nested).toEqual({ a: 1 });
    });

    it('copies the value of an own accessor property', () => {
        const event = new Payload({});
        let reads = 0;

        Object.defineProperty(event, 'secret', {
            get() {
                reads++;
                return 'value';
            },
            enumerable: true,
        });

        const [copy] = record(event).unsavedEvents;
        const descriptor = Object.getOwnPropertyDescriptor(copy, 'secret');
        expect(descriptor.value).toBe('value');
        expect(descriptor.get).toBeUndefined();

        // The copy does not run the getter again.
        const readsBefore = reads;
        expect(copy.secret).toBe('value');
        expect(reads).toBe(readsBefore);
    });

    it('does not store a getter of the class, and the getter works on the copy', async () => {
        const { recorded, delivered, loaded } = await roundTrip(new Greeted('Ada', 'Lovelace'));

        for (const event of [recorded, delivered, loaded]) {
            expect(event.full).toBe('Ada Lovelace');
            expect(Object.keys(event)).toEqual(['first', 'last']);
        }
    });

    it('rejects a value with a toJSON method', () => {
        expect(() => record(new Payload({ at: new Date() }))).toThrow('is not a JSON value');
        expect(() => record(new Payload({ at: { toJSON: () => 'text' } }))).toThrow('is not a JSON value');
    });

    it('gives the same JSON, with the same key order, to the copy and to load()', async () => {
        const { recorded, delivered, loaded } = await roundTrip(new Payload({
            zebra: 1,
            apple: { yak: [1, { y: 2, x: 3 }], bee: null },
            10: 'ten',
            mid: -0,
        }));

        expect(JSON.stringify(recorded)).toBe(JSON.stringify(loaded));
        expect(JSON.stringify(delivered)).toBe(JSON.stringify(loaded));
        expect(Object.keys(recorded)).toEqual(Object.keys(loaded));
    });
});

describe('Stored events that cannot load', () => {
    const globalStore = (aggregateUlid) => env.EVENT_STORE.getByName(aggregateUlid);

    async function appendRows(aggregateUlid, rows) {
        await globalStore(aggregateUlid).append('PayloadAggregateRoot', aggregateUlid, 0, rows);
    }

    const loadError = (aggregateUlid) => PayloadAggregateRoot.load(aggregateUlid).then(
        () => {
            throw new Error('load() must fail.');
        },
        (error) => error,
    );

    it('rejects a schema version of 0', async () => {
        const aggregateUlid = ulid();
        await appendRows(aggregateUlid, [storedEvent(1, 'Payload', { a: 1 })]);

        // append() rejects a schema version of 0, thus the row comes from SQL.
        await runInDurableObject(globalStore(aggregateUlid), (instance, state) => {
            state.storage.sql.exec('UPDATE events SET schema_version = 0 WHERE aggregate_ulid = ?', aggregateUlid);
        });

        const error = await loadError(aggregateUlid);
        expect(error.code).toBe('USAGE');
        expect(error.message).toContain('schema version 0');
    });

    it('rejects an async upcaster, without an unhandled rejection', async () => {
        const aggregateUlid = ulid();
        await appendRows(aggregateUlid, [storedEvent(1, 'AsyncUpcasted', {})]);

        const error = await loadError(aggregateUlid);
        expect(error.code).toBe('USAGE');
        expect(error.message).toContain('must be sync');
        expect(error.message).toContain('from version 1 to 2');

        // Give a late unhandled rejection the time to show.
        await new Promise((resolve) => setTimeout(resolve, 20));
    });

    it('rejects an upcaster that returns a meta or constructor key', async () => {
        const metaUlid = ulid();
        await appendRows(metaUlid, [storedEvent(1, 'MetaUpcasted', {})]);
        expect((await loadError(metaUlid)).message).toContain('"meta" property');

        const constructorUlid = ulid();
        await appendRows(constructorUlid, [storedEvent(1, 'ConstructorUpcasted', {})]);
        expect((await loadError(constructorUlid)).message).toContain('"constructor" property');
    });

    it('rejects a stored payload with a constructor key', async () => {
        const aggregateUlid = ulid();
        const row = storedEvent(1, 'Payload', {});
        await appendRows(aggregateUlid, [{ ...row, payload: '{"constructor":1}' }]);

        const error = await loadError(aggregateUlid);
        expect(error.code).toBe('USAGE');
        expect(error.message).toContain('"constructor" property');
    });

    it('gives UNKNOWN_EVENT for a schema version above the class version', async () => {
        const aggregateUlid = ulid();
        await appendRows(aggregateUlid, [storedEvent(1, 'Payload', {}, 2)]);

        expect((await loadError(aggregateUlid)).code).toBe('UNKNOWN_EVENT');
    });

    it('gives UNKNOWN_EVENT for an unknown event type', async () => {
        const aggregateUlid = ulid();
        await appendRows(aggregateUlid, [storedEvent(1, 'NeverWritten', {})]);

        expect((await loadError(aggregateUlid)).code).toBe('UNKNOWN_EVENT');
    });
});
