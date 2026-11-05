import { runInDurableObject } from 'cloudflare:test';
import { env } from 'cloudflare:workers';
import { beforeEach, describe, expect, it } from 'vitest';
import { AggregateRoot, DurableEventsError, EventConsumer, redeliver, replay, setupDurableEvents, ulid } from '../src/index.js';
import NoteAggregateRoot from './fixtures/aggregates/NoteAggregateRoot.js';
import UserAggregateRoot from './fixtures/aggregates/UserAggregateRoot.js';
import { expireLeases } from './helpers.js';

const events = import.meta.glob('./fixtures/events/*.js', { eager: true, import: 'default' });
const stub = (name) => env.EVENT_STORE.getByName(name);
const newStore = () => `metadata-${ulid()}`;

const seen = [];
let failing = false;

class Recorder extends EventConsumer {
    handle(event) {
        seen.push(event);
    }
}

class Failing extends EventConsumer {
    handle() {
        if (failing) {
            throw new Error('The consumer is down.');
        }
    }
}

// Stores its events in one named instance.
class NamedUserAggregateRoot extends UserAggregateRoot {
    static storeName = 'metadata-named-users';
}

beforeEach(() => {
    seen.length = 0;
    failing = false;
    setupDurableEvents({ events, consumers: [Recorder] });
});

// Runs a sync or async function and returns its error. Each library error is a DurableEventsError with a code.
async function caught(run, code) {
    let error;

    try {
        await run();
    } catch (caughtError) {
        error = caughtError;
    }

    expect(error).toBeInstanceOf(DurableEventsError);
    expect(error.code).toBe(code);

    return error;
}

async function storedRows(name, aggregateUlid) {
    return runInDurableObject(stub(name), (instance, state) =>
        state.storage.sql.exec('SELECT version, payload, metadata FROM events WHERE aggregate_ulid = ? ORDER BY version', aggregateUlid).toArray());
}

describe('withMetadata()', () => {
    it('gives the metadata to applyEvents(), the consumers, the event store, and load()', async () => {
        const name = newStore();
        const users = UserAggregateRoot.store(name);
        const user = users.start();

        await user.withMetadata({ actorUlid: 'actor-1', requestId: 'request-1' }).create('otar@example.com', 'hash').save();

        const custom = { actorUlid: 'actor-1', requestId: 'request-1' };
        expect(user.history[0].meta.custom).toEqual(custom);
        expect(seen[0].meta.custom).toEqual(custom);

        const loaded = await users.load(user.ulid);
        expect(loaded.history[0].meta.custom).toEqual(custom);
        expect(Object.isFrozen(loaded.history[0].meta.custom)).toBe(true);

        // The event store keeps the metadata apart from the payload.
        const [row] = await storedRows(name, user.ulid);
        expect(JSON.parse(row.metadata)).toEqual(custom);
        expect(JSON.parse(row.payload)).toEqual({ email: 'otar@example.com', passwordHash: 'hash' });
        expect(JSON.parse(JSON.stringify(seen[0]))).toEqual({ email: 'otar@example.com', passwordHash: 'hash' });
    });

    it('adds the keys of a second call, and a key replaces the same key of an earlier call', () => {
        const user = UserAggregateRoot.start();

        user.withMetadata({ actorUlid: 'actor-1', requestId: 'request-1' }).create('otar@example.com', 'hash');
        user.withMetadata({ requestId: 'request-2', trace: { hops: [1, 'two', null, true] } }).markActive();

        const [created, active] = user.unsavedEvents;
        expect(created.meta.custom).toEqual({ actorUlid: 'actor-1', requestId: 'request-1' });
        expect(active.meta.custom).toEqual({ actorUlid: 'actor-1', requestId: 'request-2', trace: { hops: [1, 'two', null, true] } });
        expect(Object.isFrozen(active.meta.custom.trace.hops)).toBe(true);
    });

    it('keeps the metadata for the later commands on the same object, also after save()', async () => {
        const user = UserAggregateRoot.store(newStore()).start().withMetadata({ actorUlid: 'actor-1' });

        await user.create('otar@example.com', 'hash').save();
        await user.markActive().save();

        expect(seen.map((event) => event.meta.custom)).toEqual([{ actorUlid: 'actor-1' }, { actorUlid: 'actor-1' }]);
    });

    it('copies the metadata, thus a later change of your object does not change the events', () => {
        const metadata = { tags: ['a'] };
        const user = UserAggregateRoot.start().withMetadata(metadata);

        metadata.tags.push('b');
        user.create('otar@example.com', 'hash');

        expect(user.unsavedEvents[0].meta.custom).toEqual({ tags: ['a'] });
        expect(Object.isFrozen(metadata.tags)).toBe(false);
    });

    it('gives a frozen empty object to an event without metadata, and stores null', async () => {
        const name = newStore();
        const user = UserAggregateRoot.store(name).start();

        await user.create('otar@example.com', 'hash').save();

        expect(seen[0].meta.custom).toEqual({});
        expect(Object.isFrozen(seen[0].meta.custom)).toBe(true);
        expect((await storedRows(name, user.ulid))[0].metadata).toBeNull();
    });

    it('accepts only a plain object with JSON values, and a failed call changes nothing', async () => {
        const user = UserAggregateRoot.start();
        const circular = {};
        circular.self = circular;

        for (const value of [null, 'text', 42, [], new Date(), new Map(), undefined]) {
            await caught(() => user.withMetadata(value), 'USAGE');
        }

        for (const value of [{ at: new Date() }, { value: undefined }, { value: Number.NaN }, { [Symbol('key')]: 1 }, circular]) {
            await caught(() => user.withMetadata(value), 'USAGE');
        }

        user.withMetadata(Object.assign(Object.create(null), { ok: 1 }));
        await caught(() => user.withMetadata({ ok: 2, bad: () => {} }), 'USAGE');
        user.create('otar@example.com', 'hash');

        expect(user.unsavedEvents[0].meta.custom).toEqual({ ok: 1 });
    });

    it('keeps a "__proto__" key as a plain property, also after save() and load()', async () => {
        const name = newStore();
        const users = UserAggregateRoot.store(name);
        const user = users.start();

        await user.withMetadata(JSON.parse('{"__proto__": {"x": 1}, "nested": {"__proto__": {"y": 2}}}')).create('otar@example.com', 'hash').save();

        for (const custom of [user.history[0].meta.custom, (await users.load(user.ulid)).history[0].meta.custom]) {
            expect(Object.hasOwn(custom, '__proto__')).toBe(true);
            expect(Object.getPrototypeOf(custom)).toBe(Object.prototype);
            expect(Object.hasOwn(custom.nested, '__proto__')).toBe(true);
            expect(custom.x).toBeUndefined();
        }

        expect((await storedRows(name, user.ulid))[0].metadata).toBe('{"__proto__":{"x":1},"nested":{"__proto__":{"y":2}}}');
    });

    it('throws for a key that is not enumerable', async () => {
        const metadata = Object.defineProperty({ actorUlid: 'actor-1' }, 'secret', { value: 'x', enumerable: false });
        const error = await caught(() => UserAggregateRoot.start().withMetadata(metadata), 'USAGE');

        expect(error.message).toContain('metadata.secret is not enumerable');
    });

    it('throws in applyEvents(), the same as recordThat()', async () => {
        class LeakyUserAggregateRoot extends UserAggregateRoot {
            applyEvents(event) {
                super.applyEvents(event);
                this.withMetadata({ version: event.meta.version });
            }
        }

        const error = await caught(() => LeakyUserAggregateRoot.start().create('otar@example.com', 'hash'), 'USAGE');
        expect(error.message).toContain('call withMetadata() in a command, not in applyEvents()');
    });

    it('counts the metadata in the size limit of one event', async () => {
        const user = UserAggregateRoot.start().withMetadata({ blob: 'm'.repeat(1_000_000) });
        const error = await caught(() => user.create('x'.repeat(950_000), 'hash'), 'PAYLOAD_TOO_LARGE');

        expect(error.message).toContain('and the metadata');
        expect(user.version).toBe(0);
        expect(user.unsavedEvents).toEqual([]);
    });

    it('throws for an aggregate from new, and for a field with the name withMetadata', async () => {
        await caught(() => new UserAggregateRoot().withMetadata({}), 'USAGE');

        class FieldAggregateRoot extends AggregateRoot {
            withMetadata = null;
        }

        const error = await caught(() => FieldAggregateRoot.start(), 'USAGE');
        expect(error.message).toContain('"withMetadata"');
    });
});

describe('meta.custom after the save()', () => {
    it('gives the metadata to redeliver() and replay(), and keeps it out of ConsumerError.toJSON()', async () => {
        const name = newStore();
        const users = UserAggregateRoot.store(name);
        const user = users.start();

        setupDurableEvents({ events, consumers: [Recorder, Failing] });
        failing = true;

        const error = await caught(() => user.withMetadata({ ip: '192.0.2.1' }).create('otar@example.com', 'hash').save(), 'CONSUMER_FAILED');
        expect(JSON.stringify(error.toJSON())).not.toContain('192.0.2.1');

        failing = false;
        seen.length = 0;
        expect(await users.redeliver(user.ulid)).toBe(1);
        expect(seen.map((event) => event.meta.custom)).toEqual([{ ip: '192.0.2.1' }]);

        seen.length = 0;
        await replay({ store: name, consumers: [Recorder] });
        expect(seen.map((event) => event.meta.custom)).toEqual([{ ip: '192.0.2.1' }]);
    });

    it('gives the stored meta to the events that the delivery reads from the event store', async () => {
        const name = newStore();
        const user = UserAggregateRoot.store(name).start().withMetadata({ actorUlid: 'actor-1' });

        setupDurableEvents({ events, consumers: [Recorder, Failing] });
        failing = true;
        await caught(() => user.create('otar@example.com', 'hash').save(), 'CONSUMER_FAILED');

        // The next save() delivers version 1 again. Both events come from a page of ack(), not from memory.
        failing = false;
        seen.length = 0;
        await user.withMetadata({ requestId: 'request-2' }).markActive().save();

        expect(seen.map(({ meta }) => [meta.version, meta.aggregateType, meta.aggregateUlid, meta.store, meta.custom])).toEqual([
            [1, 'UserAggregateRoot', user.ulid, name, { actorUlid: 'actor-1' }],
            [2, 'UserAggregateRoot', user.ulid, name, { actorUlid: 'actor-1', requestId: 'request-2' }],
        ]);
    });

    it('erases the metadata with the payload in forget()', async () => {
        const name = newStore();
        const users = UserAggregateRoot.store(name);
        const user = users.start();

        await user.withMetadata({ ip: '192.0.2.1' }).create('otar@example.com', 'hash').save();
        expect(await users.forget(user.ulid)).toBe(1);

        expect(await storedRows(name, user.ulid)).toEqual([{ version: 1, payload: '{}', metadata: null }]);
    });

    it('counts the metadata in the size of a load() page', async () => {
        const notes = NoteAggregateRoot.start().withMetadata({ blob: 'm'.repeat(800_000) });

        // Two save() calls, because one RPC call can have a maximum of 32 MiB.
        for (let save = 0; save < 2; save++) {
            for (let i = 0; i < 4; i++) {
                notes.add('x'.repeat(1_000_000));
            }

            await notes.save();
        }

        // Each row has approximately 3.6 MB as UTF-16. Without the metadata, a page would have 8 rows.
        const page = await stub(notes.ulid).load(notes.ulid);
        expect(page.rows.map((row) => row.version)).toEqual([1, 2, 3, 4]);
        expect(page.complete).toBe(false);

        const loaded = await NoteAggregateRoot.load(notes.ulid);
        expect(loaded.version).toBe(8);
    }, 30_000);
});

describe('an events table without the metadata column', () => {
    // The events table of version 0.3.
    const OLD_EVENTS_TABLE = `
        CREATE TABLE events (
            sequence       INTEGER PRIMARY KEY,
            event_ulid     TEXT    NOT NULL,
            aggregate_type TEXT    NOT NULL,
            aggregate_ulid TEXT    NOT NULL,
            version        INTEGER NOT NULL,
            type           TEXT    NOT NULL,
            schema_version INTEGER NOT NULL DEFAULT 1,
            payload        TEXT    NOT NULL,
            created_at     TEXT    NOT NULL,
            UNIQUE (aggregate_ulid, version)
        )
    `;

    it('adds the column, gives the old events empty metadata, and stores new metadata', async () => {
        const name = newStore();
        const userUlid = ulid();

        await runInDurableObject(stub(name), (instance, state) => {
            state.storage.sql.exec(OLD_EVENTS_TABLE);
            state.storage.sql.exec(
                'INSERT INTO events (event_ulid, aggregate_type, aggregate_ulid, version, type, schema_version, payload, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
                ulid(),
                'UserAggregateRoot',
                userUlid,
                1,
                'UserCreated',
                1,
                JSON.stringify({ email: 'otar@example.com', passwordHash: 'hash' }),
                new Date().toISOString(),
            );
        });

        const users = UserAggregateRoot.store(name);
        const user = await users.load(userUlid);
        expect(user.history[0].meta.custom).toEqual({});

        const columns = await runInDurableObject(stub(name), (instance, state) =>
            state.storage.sql.exec('PRAGMA table_info(events)').toArray().map((column) => column.name));
        expect(columns).toContain('metadata');

        await user.withMetadata({ actorUlid: 'actor-1' }).markActive().save();
        expect((await users.load(userUlid)).history.map((event) => event.meta.custom)).toEqual([{}, { actorUlid: 'actor-1' }]);
    });
});

describe('meta.store', () => {
    it('names the event store instance in recordThat(), in the delivery, and in load()', async () => {
        const name = newStore();
        const cases = [
            [UserAggregateRoot, UserAggregateRoot.start(), () => 'global'],
            [NamedUserAggregateRoot, NamedUserAggregateRoot.start(), () => 'metadata-named-users'],
            [UserAggregateRoot, UserAggregateRoot.store(name).start(), () => name],
        ];

        for (const [AggregateClass, user, expected] of cases) {
            seen.length = 0;
            user.create('otar@example.com', 'hash');
            expect(user.unsavedEvents[0].meta.store).toBe(expected());

            await user.save();
            expect(seen[0].meta.store).toBe(expected());

            const loaded = await (expected() === name ? AggregateClass.store(name) : AggregateClass).load(user.ulid);
            expect(loaded.history[0].meta.store).toBe(expected());
        }
    });

    it('is the ULID of the aggregate for a per-aggregate class', async () => {
        const notes = NoteAggregateRoot.start();
        await notes.add('Buy milk').save();

        expect(seen[0].meta.store).toBe(notes.ulid);
    });

    it('names the instance in a redelivery of a sweep and in replay()', async () => {
        const name = newStore();
        const user = UserAggregateRoot.store(name).start();

        setupDurableEvents({ events, consumers: [Recorder, Failing] });
        failing = true;
        await caught(() => user.create('otar@example.com', 'hash').save(), 'CONSUMER_FAILED');

        failing = false;
        seen.length = 0;
        await expireLeases(name);
        expect((await redeliver({ store: name })).events).toBe(1);
        expect(seen.map((event) => event.meta.store)).toEqual([name]);

        seen.length = 0;
        await replay({ store: name, consumers: [Recorder] });
        expect(seen.map((event) => event.meta.store)).toEqual([name]);
    });
});
