import { runInDurableObject } from 'cloudflare:test';
import { env } from 'cloudflare:workers';
import { beforeEach, describe, expect, it } from 'vitest';
import { AggregateRoot, ConcurrencyError, ConsumerError, configure, ulid } from '../src/index.js';
import NoteAggregateRoot from './fixtures/aggregates/NoteAggregateRoot.js';
import UserAggregateRoot from './fixtures/aggregates/UserAggregateRoot.js';
import { received } from './fixtures/consumers/RecordingConsumer.js';
import UserCreated from './fixtures/events/UserCreated.js';
import UserMarkedActive from './fixtures/events/UserMarkedActive.js';

// A binding whose append() fails with the given error for the first calls: after the store call, or before it.
function flakyBinding(error, { afterStore, failures = 1 }) {
    const calls = { append: 0 };

    const binding = {
        getByName(name) {
            const stub = env.EVENT_STORE.getByName(name);

            return {
                load: (...args) => stub.load(...args),
                async append(...args) {
                    calls.append++;

                    if (calls.append <= failures && !afterStore) {
                        throw error;
                    }

                    const result = await stub.append(...args);

                    if (calls.append <= failures) {
                        throw error;
                    }

                    return result;
                },
            };
        },
    };

    return { binding, calls };
}

beforeEach(() => {
    configure({
        events: import.meta.glob('./fixtures/events/*.js', { eager: true, import: 'default' }),
        consumers: import.meta.glob('./fixtures/consumers/*.js', { eager: true, import: 'default' }),
    });
    received.length = 0;
});

describe('AggregateRoot', () => {
    it('records, saves, and loads events', async () => {
        const userUlid = ulid();
        const user = await UserAggregateRoot.load(userUlid);
        expect(user.version).toBe(0);

        await user.create('otar@example.com', 'hash').markActive().save();
        expect(received.map((event) => event.meta.type)).toEqual(['UserCreated', 'UserMarkedActive']);
        expect(received.map((event) => event.meta.version)).toEqual([1, 2]);

        const loaded = await UserAggregateRoot.load(userUlid);
        expect(loaded.ulid).toBe(userUlid);
        expect(loaded.version).toBe(2);
        expect(loaded.email).toBe('otar@example.com');
        expect(loaded.active).toBe(true);
        expect(loaded.history[0]).toBeInstanceOf(UserCreated);
        expect(loaded.history.map((event) => event.meta)).toEqual(received.map((event) => event.meta));
        expect(received).toHaveLength(2);
    });

    it('applies the rules of the aggregate', async () => {
        const user = await UserAggregateRoot.load(ulid());
        expect(() => user.markActive()).toThrow('The user does not exist.');

        user.create('otar@example.com', 'hash');
        expect(() => user.create('otar@example.com', 'hash')).toThrow('The user exists already.');
        expect(user.version).toBe(1);
    });

    it('throws a ConcurrencyError, and keeps the new events', async () => {
        const userUlid = ulid();
        await (await UserAggregateRoot.load(userUlid)).create('otar@example.com', 'hash').save();

        const first = await UserAggregateRoot.load(userUlid);
        const second = await UserAggregateRoot.load(userUlid);
        await first.markActive().save();
        second.markActive();

        await expect(second.save()).rejects.toBeInstanceOf(ConcurrencyError);
        await expect(second.save()).rejects.toBeInstanceOf(ConcurrencyError);
        expect((await UserAggregateRoot.load(userUlid)).version).toBe(2);
    });

    it('keeps an event that recordThat() adds while save() runs', async () => {
        const userUlid = ulid();
        const user = await UserAggregateRoot.load(userUlid);

        const saving = user.create('otar@example.com', 'hash').save();

        // Wait until save() calls the event store. The call needs I/O, thus it is still open.
        for (let i = 0; i < 20; i++) {
            await null;
        }

        user.markActive();
        await saving;
        await user.save();

        const loaded = await UserAggregateRoot.load(userUlid);
        expect(loaded.version).toBe(2);
        expect(loaded.active).toBe(true);
    });

    it('allows one save() at a time for one aggregate', async () => {
        const user = await UserAggregateRoot.load(ulid());
        const saving = user.create('otar@example.com', 'hash').save();

        await expect(user.save()).rejects.toThrow('save() runs already');
        await saving;
        expect((await UserAggregateRoot.load(user.ulid)).version).toBe(1);
    });

    it('throws a ConsumerError, and keeps the stored events', async () => {
        const userUlid = ulid();
        const user = await UserAggregateRoot.load(userUlid);
        const error = await user.create('fail@example.com', 'hash').markActive().save().catch((caught) => caught);

        expect(error).toBeInstanceOf(ConsumerError);
        expect(error.consumer).toBe('FailingConsumer');
        expect(error.event.meta.type).toBe('UserCreated');
        expect(error.cause.message).toBe('Consumer failure for the test.');
        expect(received).toEqual([]);
        expect((await UserAggregateRoot.load(userUlid)).version).toBe(2);

        await user.save();
        expect(received).toEqual([]);
    });

    it('rejects events that are not valid', async () => {
        const user = await UserAggregateRoot.load(ulid());
        expect(() => user.recordThat(new UserCreated(new Date(), 'hash'))).toThrow('UserCreated.email is not a JSON value');
        expect(() => user.recordThat(new UserCreated('otar@example.com'))).toThrow('UserCreated.passwordHash is not a JSON value');
        expect(() => user.recordThat(new UserCreated([, 'a'], 'hash'))).toThrow('UserCreated.email[0] is not a JSON value');

        class UserDeleted {}
        expect(() => user.recordThat(new UserDeleted())).toThrow('UserDeleted is not an event class');

        const readOnly = new UserCreated('otar@example.com', 'hash');
        Object.defineProperty(readOnly, 'email', { value: 'otar@example.com', enumerable: true, configurable: false });
        expect(() => user.recordThat(readOnly)).toThrow('UserCreated.email is read-only');

        const event = new UserCreated('otar@example.com', 'hash');
        user.recordThat(event);
        expect(() => user.recordThat(event)).toThrow('"meta" is reserved');
        expect(user.version).toBe(1);
    });

    it('freezes events, and keeps the metadata out of the payload', async () => {
        const notes = await NoteAggregateRoot.load(ulid());
        await notes.add('Buy milk', Object.freeze([{ name: 'home' }])).save();

        const [event] = received;
        expect(Object.isFrozen(event)).toBe(true);
        expect(Object.isFrozen(event.tags)).toBe(true);
        expect(Object.isFrozen(event.tags[0])).toBe(true);
        expect(JSON.parse(JSON.stringify(event))).toEqual({ text: 'Buy milk', tags: [{ name: 'home' }] });
        expect(event.meta).toMatchObject({
            type: 'NoteAdded',
            aggregateType: 'NoteAggregateRoot',
            aggregateUlid: notes.ulid,
            version: 1,
        });
    });

    it('rejects a ULID that is not valid, and an aggregate from new', async () => {
        await expect(UserAggregateRoot.load('01m6dph31jq5fh3fpgsx0ykf5x')).rejects.toThrow('is not a valid ULID');
        expect(() => new UserAggregateRoot().create('otar@example.com', 'hash')).toThrow('make an aggregate with load()');
    });

    it('gives each event its own copies, and freezes only them', async () => {
        const tags = [{ name: 'home' }];
        const notes = await NoteAggregateRoot.load(ulid());
        await notes.add('Buy milk', tags).save();

        const [event] = received;
        expect(Object.isFrozen(event.tags[0])).toBe(true);
        expect(Object.isFrozen(tags)).toBe(false);
        expect(Object.isFrozen(tags[0])).toBe(false);

        tags.push({ name: 'work' });
        expect(event.tags).toEqual([{ name: 'home' }]);
    });

    it('rejects an event that is frozen already', async () => {
        const user = await UserAggregateRoot.load(ulid());
        const event = Object.freeze(new UserCreated('otar@example.com', 'hash'));

        expect(() => user.recordThat(event)).toThrow('UserCreated is not extensible. Do not freeze or seal events');
        expect(user.version).toBe(0);
    });

    it('rejects recordThat() in applyEvents()', async () => {
        class EagerAggregateRoot extends AggregateRoot {
            applyEvents(event) {
                if (event instanceof UserCreated) {
                    this.recordThat(new UserMarkedActive());
                }
            }
        }

        const aggregate = await EagerAggregateRoot.load(ulid());
        expect(() => aggregate.recordThat(new UserCreated('otar@example.com', 'hash'))).toThrow('call recordThat() in a command, not in applyEvents()');
        expect(aggregate.version).toBe(0);
    });

    it('stores the events one time after a reset of the Durable Object', async () => {
        const reset = Object.assign(new Error('Durable Object reset because its code was updated.'), { durableObjectReset: true });
        const { binding, calls } = flakyBinding(reset, { afterStore: true });
        env.FLAKY_STORE = binding;

        class ResetUserAggregateRoot extends UserAggregateRoot {
            static binding = 'FLAKY_STORE';
        }

        const user = await ResetUserAggregateRoot.load(ulid());
        await user.create('otar@example.com', 'hash').markActive().save();

        expect(calls.append).toBe(2);
        expect((await env.EVENT_STORE.getByName('global').load(user.ulid)).rows).toHaveLength(2);
        expect(received).toHaveLength(2);
        delete env.FLAKY_STORE;
    });

    it('stores the rest of the events after a failed save() that stored the first ones', async () => {
        const reset = Object.assign(new Error('Durable Object reset because its code was updated.'), { durableObjectReset: true });
        const { binding } = flakyBinding(reset, { afterStore: true, failures: 2 });
        env.FLAKY_STORE = binding;

        class TwiceResetUserAggregateRoot extends UserAggregateRoot {
            static binding = 'FLAKY_STORE';
        }

        const user = await TwiceResetUserAggregateRoot.load(ulid());
        const saving = user.create('otar@example.com', 'hash').save();

        // Wait until save() calls the event store, then record one more event.
        for (let i = 0; i < 20; i++) {
            await null;
        }

        user.markActive();
        await expect(saving).rejects.toThrow('Durable Object reset');
        await user.save();

        expect((await env.EVENT_STORE.getByName('global').load(user.ulid)).rows).toHaveLength(2);
        expect(received.map((event) => event.meta.type)).toEqual(['UserCreated', 'UserMarkedActive']);
        delete env.FLAKY_STORE;
    });

    it('does not retry other errors', async () => {
        const { binding, calls } = flakyBinding(new Error('Something else failed.'), { afterStore: false });
        env.FLAKY_STORE = binding;

        class FailingUserAggregateRoot extends UserAggregateRoot {
            static binding = 'FLAKY_STORE';
        }

        const user = await FailingUserAggregateRoot.load(ulid());
        await expect(user.create('otar@example.com', 'hash').save()).rejects.toThrow('Something else failed.');

        expect(calls.append).toBe(1);
        expect((await env.EVENT_STORE.getByName('global').load(user.ulid)).rows).toEqual([]);
        delete env.FLAKY_STORE;
    });

    it('rejects an async applyEvents()', async () => {
        class AsyncAggregateRoot extends AggregateRoot {
            async applyEvents() {}
        }

        const aggregate = await AsyncAggregateRoot.load(ulid());
        expect(() => aggregate.recordThat(new UserCreated('otar@example.com', 'hash'))).toThrow('must be sync');
    });

    it('rejects a payload that is too large, and stores nothing', async () => {
        const notes = await NoteAggregateRoot.load(ulid());
        await expect(notes.add('x'.repeat(2_000_000)).save()).rejects.toThrow('The maximum is');
        expect((await NoteAggregateRoot.load(notes.ulid)).version).toBe(0);
    });

    it('loads an aggregate only with its own class', async () => {
        class OtherAggregateRoot extends AggregateRoot {}

        const userUlid = ulid();
        await (await UserAggregateRoot.load(userUlid)).create('otar@example.com', 'hash').save();
        await expect(OtherAggregateRoot.load(userUlid)).rejects.toThrow('is a UserAggregateRoot, not a OtherAggregateRoot');
    });
});

describe('EventStore', () => {
    it('keeps the events of a per-aggregate class in its own instance', async () => {
        const noteUlid = ulid();
        await (await NoteAggregateRoot.load(noteUlid)).add('One').add('Two').save();

        expect((await env.EVENT_STORE.getByName(noteUlid).load(noteUlid)).rows).toHaveLength(2);
        expect((await env.EVENT_STORE.getByName('global').load(noteUlid)).rows).toEqual([]);
        expect((await NoteAggregateRoot.load(noteUlid)).notes).toEqual(['One', 'Two']);
    });

    it('uses the event store that store() names', async () => {
        const userUlid = ulid();
        const user = await UserAggregateRoot.store('tenant-1').load(userUlid);
        await user.create('otar@example.com', 'hash').save();
        await user.markActive().save();

        expect((await env.EVENT_STORE.getByName('tenant-1').load(userUlid)).rows).toHaveLength(2);
        expect((await env.EVENT_STORE.getByName('global').load(userUlid)).rows).toEqual([]);
        expect((await UserAggregateRoot.store('tenant-1').load(userUlid)).active).toBe(true);
        expect((await UserAggregateRoot.load(userUlid)).version).toBe(0);
        expect(() => UserAggregateRoot.store('')).toThrow('store() needs a name');
    });

    it('loads an aggregate of more than 32 MiB in pages', async () => {
        const notes = await NoteAggregateRoot.load(ulid());
        const text = 'x'.repeat(1_800_000);

        // Two save() calls, because one RPC call can have a maximum of 32 MiB.
        for (let save = 0; save < 2; save++) {
            for (let i = 0; i < 10; i++) {
                notes.add(text);
            }

            await notes.save();
        }

        const firstPage = await env.EVENT_STORE.getByName(notes.ulid).load(notes.ulid);
        expect(firstPage.complete).toBe(false);
        expect(firstPage.rows).toHaveLength(4);

        const loaded = await NoteAggregateRoot.load(notes.ulid);
        expect(loaded.version).toBe(20);
        expect(loaded.notes.every((note) => note === text)).toBe(true);

        await loaded.add('One more').save();
        expect((await NoteAggregateRoot.load(notes.ulid)).version).toBe(21);
    });

    it('accepts a retry of an append() after a lost response', async () => {
        const store = env.EVENT_STORE.getByName('global');
        const aggregateUlid = ulid();
        const event = { eventUlid: ulid(), version: 1, type: 'UserCreated', schemaVersion: 1, payload: '{}', createdAt: new Date().toISOString() };

        expect(await store.append('UserAggregateRoot', aggregateUlid, 0, [event])).toEqual({ stored: true, lastVersion: 1 });
        expect(await store.append('UserAggregateRoot', aggregateUlid, 0, [event])).toEqual({ stored: true, lastVersion: 1 });
        expect((await store.load(aggregateUlid)).rows).toHaveLength(1);

        const otherEvent = { ...event, eventUlid: ulid() };
        expect(await store.append('UserAggregateRoot', aggregateUlid, 0, [otherEvent])).toEqual({ stored: false, lastVersion: 1 });
    });

    it('stores only the rest of a batch whose first part is stored already', async () => {
        const store = env.EVENT_STORE.getByName('global');
        const aggregateUlid = ulid();
        const first = { eventUlid: ulid(), version: 1, type: 'UserCreated', schemaVersion: 1, payload: '{}', createdAt: new Date().toISOString() };
        const second = { ...first, eventUlid: ulid(), version: 2, type: 'UserMarkedActive' };

        await store.append('UserAggregateRoot', aggregateUlid, 0, [first]);
        expect(await store.append('UserAggregateRoot', aggregateUlid, 0, [first, second])).toEqual({ stored: true, lastVersion: 2 });
        expect((await store.load(aggregateUlid)).rows.map((row) => row.event_ulid)).toEqual([first.eventUlid, second.eventUlid]);
    });

    it('rejects a batch whose first part is not the stored event', async () => {
        const store = env.EVENT_STORE.getByName('global');
        const aggregateUlid = ulid();
        const stored = { eventUlid: ulid(), version: 1, type: 'UserCreated', schemaVersion: 1, payload: '{}', createdAt: new Date().toISOString() };
        const other = { ...stored, eventUlid: ulid() };
        const second = { ...stored, eventUlid: ulid(), version: 2, type: 'UserMarkedActive' };

        await store.append('UserAggregateRoot', aggregateUlid, 0, [stored]);
        expect(await store.append('UserAggregateRoot', aggregateUlid, 0, [other, second])).toEqual({ stored: false, lastVersion: 1 });
        expect((await store.load(aggregateUlid)).rows).toHaveLength(1);
    });

    it('stores nothing for a load() of an unknown aggregate', async () => {
        const noteUlid = ulid();
        await NoteAggregateRoot.load(noteUlid);

        const tables = await runInDurableObject(env.EVENT_STORE.getByName(noteUlid), (instance, state) =>
            state.storage.sql.exec("SELECT name FROM sqlite_master WHERE type = 'table'").toArray());
        expect(tables).toEqual([]);
    });
});
