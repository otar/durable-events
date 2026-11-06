import { runInDurableObject } from 'cloudflare:test';
import { env } from 'cloudflare:workers';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { AggregateRoot, ConcurrencyError, ConsumerError, DurableEventsError, setupDurableEvents, ulid } from '../src/index.js';
import NoteAggregateRoot from './fixtures/aggregates/NoteAggregateRoot.js';
import UserAggregateRoot from './fixtures/aggregates/UserAggregateRoot.js';
import { received } from './fixtures/consumers/RecordingConsumer.js';
import UserCreated from './fixtures/events/UserCreated.js';
import UserMarkedActive from './fixtures/events/UserMarkedActive.js';
import { faultyBinding } from './helpers.js';

// An aggregate class that uses the binding FLAKY_STORE. Each test puts a faulty binding there.
class FlakyUserAggregateRoot extends UserAggregateRoot {
    static binding = 'FLAKY_STORE';
}

const reset = () => Object.assign(new Error('Durable Object reset because its code was updated.'), { durableObjectReset: true });

beforeEach(() => {
    setupDurableEvents({
        events: import.meta.glob('./fixtures/events/*.js', { eager: true, import: 'default' }),
        consumers: import.meta.glob('./fixtures/consumers/*.js', { eager: true, import: 'default' }),
    });
    received.length = 0;
});

afterEach(() => {
    delete env.FLAKY_STORE;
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

        const error = await second.save().catch((caught) => caught);
        expect(error).toBeInstanceOf(ConcurrencyError);
        expect(error).toBeInstanceOf(DurableEventsError);
        expect(error).toMatchObject({ code: 'CONCURRENCY', aggregateType: 'UserAggregateRoot', aggregateUlid: userUlid, expectedVersion: 1, actualVersion: 2 });
        expect(error.storedEvents).toEqual([]);
        expect(error.message).toContain('No new event is stored.');

        await expect(second.save()).rejects.toBeInstanceOf(ConcurrencyError);
        expect((await UserAggregateRoot.load(userUlid)).version).toBe(2);
    });

    it('keeps an event that recordThat() adds while save() runs', async () => {
        const userUlid = ulid();
        const user = await UserAggregateRoot.load(userUlid);

        // save() takes its copy of the new events at once. Thus an event that recordThat() adds later is for the next save().
        const saving = user.create('otar@example.com', 'hash').save();
        user.markActive();
        await saving;
        expect(user.unsavedEvents.map((event) => event.meta.type)).toEqual(['UserMarkedActive']);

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
        expect(error.code).toBe('CONSUMER_FAILED');
        expect(error.consumer).toBe('FailingConsumer');
        expect(error.event.meta.type).toBe('UserCreated');
        expect(error.cause.message).toBe('Consumer failure for the test.');

        // The delivery stops just before the failed event, thus both events are undelivered.
        // The other consumer has them already, and the next delivery gives them to it again.
        expect(error.undelivered.map((meta) => meta.version)).toEqual([1, 2]);
        expect(received.map((event) => event.meta.version)).toEqual([1, 2]);
        expect((await UserAggregateRoot.load(userUlid)).version).toBe(2);

        // A save() without new events delivers nothing.
        await user.save();
        expect(received.map((event) => event.meta.version)).toEqual([1, 2]);
    });

    it('keeps the payloads out of the log data of a ConsumerError', async () => {
        const user = await UserAggregateRoot.load(ulid());
        const error = await user.create('fail@example.com', 'secret-hash').save().catch((caught) => caught);

        expect(Object.keys(error)).not.toContain('event');
        expect(Object.keys(error)).not.toContain('events');
        expect(JSON.stringify(error)).not.toContain('fail@example.com');
        expect(JSON.stringify(error)).not.toContain('secret-hash');
        expect(error.toJSON()).toMatchObject({
            code: 'CONSUMER_FAILED',
            consumer: 'FailingConsumer',
            event: { type: 'UserCreated', version: 1, aggregateUlid: user.ulid },
            cause: { message: 'Consumer failure for the test.' },
        });
        expect(error.event.email).toBe('fail@example.com');
    });

    it('rejects events that are not valid', async () => {
        const user = await UserAggregateRoot.load(ulid());
        expect(() => user.recordThat(new UserCreated(new Date(), 'hash'))).toThrow('UserCreated.email is not a JSON value');
        expect(() => user.recordThat(new UserCreated('otar@example.com'))).toThrow('UserCreated.passwordHash is not a JSON value');
        expect(() => user.recordThat(new UserCreated([, 'a'], 'hash'))).toThrow('UserCreated.email[0] is not a JSON value');

        class UserDeleted {}
        expect(() => user.recordThat(new UserDeleted())).toThrow('UserDeleted is not an event class');

        const hidden = new UserCreated('otar@example.com', 'hash');
        Object.defineProperty(hidden, 'secret', { value: 'x', enumerable: false });
        expect(() => user.recordThat(hidden)).toThrow('UserCreated.secret is not enumerable');

        const symbol = new UserCreated('otar@example.com', 'hash');
        symbol[Symbol('id')] = 1;
        expect(() => user.recordThat(symbol)).toThrow('has a property with a symbol key');

        const event = new UserCreated('otar@example.com', 'hash');
        user.recordThat(event);
        expect(() => user.recordThat(event)).toThrow('this UserCreated object is recorded already');
        expect(() => user.recordThat(user.unsavedEvents[0])).toThrow('"meta" is reserved');

        // An event as the prototype: the stored payload would not have the values of the prototype.
        expect(() => user.recordThat(Object.create(new UserCreated('other@example.com', 'hash')))).toThrow('has another object as its prototype');
        expect(() => user.recordThat(Object.create(user.unsavedEvents[0]))).toThrow('has another object as its prototype');

        // A plain object as the prototype: the class is Object, which is not in the events folder.
        expect(() => user.recordThat(Object.create({ email: 'other@example.com' }))).toThrow('Object is not an event class from the events folder');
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
        await expect(UserAggregateRoot.load('01m6dph31jq5fh3fpgsx0ykf5x')).rejects.toMatchObject({ code: 'INVALID_ULID' });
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

    it('accepts a frozen event, and does not change the event object', async () => {
        const user = await UserAggregateRoot.load(ulid());
        const event = Object.freeze(new UserCreated('otar@example.com', 'hash'));

        await user.recordThat(event).save();
        expect(Object.hasOwn(event, 'meta')).toBe(false);
        expect(received[0]).not.toBe(event);
        expect(received[0]).toBeInstanceOf(UserCreated);
        expect(received[0].email).toBe('otar@example.com');
    });

    it('applies the same values that load() gives later', async () => {
        class OrderPlaced {
            #total = 10;

            constructor() {
                this.amount = -0;
            }

            get total() {
                return this.#total;
            }
        }

        class OrderAggregateRoot extends AggregateRoot {
            totals = [];

            applyEvents(event) {
                // The copy has no private field, thus the getter throws a TypeError, at record and at load.
                this.totals.push(event.total);
            }
        }

        setupDurableEvents({ events: { './events/OrderPlaced.js': OrderPlaced } });
        const order = await OrderAggregateRoot.load(ulid());
        expect(() => order.recordThat(new OrderPlaced())).toThrow(TypeError);
        expect(order.version).toBe(0);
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

    it('rejects an async applyEvents()', async () => {
        class AsyncAggregateRoot extends AggregateRoot {
            async applyEvents() {}
        }

        const aggregate = await AsyncAggregateRoot.load(ulid());
        expect(() => aggregate.recordThat(new UserCreated('otar@example.com', 'hash'))).toThrow('must be sync');
    });

    it('rejects a payload that is too large at once, and keeps the aggregate usable', async () => {
        const notes = await NoteAggregateRoot.load(ulid());

        const error = (() => {
            try {
                notes.add('x'.repeat(2_000_000));
            } catch (caught) {
                return caught;
            }
        })();

        expect(error).toMatchObject({ code: 'PAYLOAD_TOO_LARGE' });
        expect(error.message).toContain('The maximum is');
        expect(notes.version).toBe(0);
        expect(notes.notes).toEqual([]);

        await notes.add('Small').save();
        expect((await NoteAggregateRoot.load(notes.ulid)).notes).toEqual(['Small']);
    });

    it('counts the payload size in UTF-8 bytes', async () => {
        const notes = await NoteAggregateRoot.load(ulid());

        // 700,000 characters of 3 bytes each: 2,100,000 bytes, but fewer characters than the maximum.
        expect(() => notes.add('€'.repeat(700_000))).toThrow('The maximum is');
    });

    it('loads an aggregate only with its own class', async () => {
        class OtherAggregateRoot extends AggregateRoot {}

        const userUlid = ulid();
        await (await UserAggregateRoot.load(userUlid)).create('otar@example.com', 'hash').save();

        const error = await OtherAggregateRoot.load(userUlid).catch((caught) => caught);
        expect(error.code).toBe('AGGREGATE_TYPE_MISMATCH');
        expect(error.message).toContain(`${userUlid} belongs to UserAggregateRoot, not to OtherAggregateRoot.`);
    });
});

describe('Retries', () => {
    it('stores the events one time after a reset of the Durable Object', async () => {
        const { binding, calls } = faultyBinding({ method: 'append', error: reset(), afterStore: true });
        env.FLAKY_STORE = binding;

        const user = await FlakyUserAggregateRoot.load(ulid());
        await user.create('otar@example.com', 'hash').markActive().save();

        // The first stub stays broken. The second try works only with a new stub.
        expect(calls.append).toBe(2);
        expect((await env.EVENT_STORE.getByName('global').load(user.ulid)).rows).toHaveLength(2);
        expect(received).toHaveLength(2);
    });

    it('retries a reset before the event store gets the call', async () => {
        const { binding, calls } = faultyBinding({ method: 'append', error: reset() });
        env.FLAKY_STORE = binding;

        const user = await FlakyUserAggregateRoot.load(ulid());
        await user.create('otar@example.com', 'hash').save();

        expect(calls.append).toBe(2);
        expect((await env.EVENT_STORE.getByName('global').load(user.ulid)).rows).toHaveLength(1);
    });

    it('retries an error with retryable, but not with overloaded', async () => {
        const retryable = Object.assign(new Error('Network connection lost.'), { retryable: true });
        const first = faultyBinding({ method: 'append', error: retryable });
        env.FLAKY_STORE = first.binding;

        await (await FlakyUserAggregateRoot.load(ulid())).create('otar@example.com', 'hash').save();
        expect(first.calls.append).toBe(2);

        const overloaded = Object.assign(new Error('Durable Object is overloaded.'), { retryable: true, overloaded: true });
        const second = faultyBinding({ method: 'append', error: overloaded });
        env.FLAKY_STORE = second.binding;

        const user = await FlakyUserAggregateRoot.load(ulid());
        await expect(user.create('otar@example.com', 'hash').save()).rejects.toThrow('overloaded');
        expect(second.calls.append).toBe(1);
    });

    it('tries a call three times at most', async () => {
        const { binding, calls } = faultyBinding({ method: 'append', error: reset(), failures: 5 });
        env.FLAKY_STORE = binding;

        const user = await FlakyUserAggregateRoot.load(ulid());
        await expect(user.create('otar@example.com', 'hash').save()).rejects.toThrow('Durable Object reset');
        expect(calls.append).toBe(3);
    });

    it('retries load() after a reset', async () => {
        const userUlid = ulid();
        await (await UserAggregateRoot.load(userUlid)).create('otar@example.com', 'hash').save();

        // The aggregate type of the stored events is UserAggregateRoot, thus the test uses a binding override on it.
        const { binding, calls } = faultyBinding({ method: 'load', error: reset() });
        env.FLAKY_STORE = binding;

        class FlakyLoadUserAggregateRoot extends AggregateRoot {
            static binding = 'FLAKY_STORE';
            static formerNames = ['UserAggregateRoot'];
        }

        expect((await FlakyLoadUserAggregateRoot.load(userUlid)).version).toBe(1);
        expect(calls.load).toBe(2);
    });

    it('stores the rest of the events after a failed save() that stored the first ones', async () => {
        const { binding } = faultyBinding({ method: 'append', error: reset(), afterStore: true, failures: 3 });
        env.FLAKY_STORE = binding;

        const user = await FlakyUserAggregateRoot.load(ulid());
        const saving = user.create('otar@example.com', 'hash').save();

        // save() took its copy of the new events. This event is for the next save().
        user.markActive();
        await expect(saving).rejects.toThrow('Durable Object reset');
        await user.save();

        expect((await env.EVENT_STORE.getByName('global').load(user.ulid)).rows).toHaveLength(2);
        expect(received.map((event) => event.meta.type)).toEqual(['UserCreated', 'UserMarkedActive']);
    });

    it('does not retry other errors', async () => {
        const { binding, calls } = faultyBinding({ method: 'append', error: new Error('Something else failed.') });
        env.FLAKY_STORE = binding;

        const user = await FlakyUserAggregateRoot.load(ulid());
        await expect(user.create('otar@example.com', 'hash').save()).rejects.toThrow('Something else failed.');

        expect(calls.append).toBe(1);
        expect((await env.EVENT_STORE.getByName('global').load(user.ulid)).rows).toEqual([]);
    });
});

describe('EventStore', () => {
    it('keeps the events of a class without storeName in the instance of setupDurableEvents()', async () => {
        const noteUlid = ulid();
        await (await NoteAggregateRoot.load(noteUlid)).add('One').add('Two').save();
        expect((await env.EVENT_STORE.getByName('global').load(noteUlid)).rows).toHaveLength(2);

        setupDurableEvents({ events: import.meta.glob('./fixtures/events/*.js', { eager: true, import: 'default' }), store: 'main-notes' });
        const otherUlid = ulid();
        await (await NoteAggregateRoot.load(otherUlid)).add('Three').save();

        expect((await env.EVENT_STORE.getByName('main-notes').load(otherUlid)).rows).toHaveLength(1);
        expect((await env.EVENT_STORE.getByName('global').load(otherUlid)).rows).toEqual([]);
        expect((await NoteAggregateRoot.load(otherUlid)).notes).toEqual(['Three']);
        expect((await NoteAggregateRoot.load(noteUlid)).version).toBe(0);
    });

    it('needs store(name) for each call of a class with storeName = null', async () => {
        class ChatAggregateRoot extends NoteAggregateRoot {
            static storeName = null;
        }

        const chatUlid = ulid();
        await expect(ChatAggregateRoot.load(chatUlid)).rejects.toMatchObject({ code: 'USAGE' });
        expect(() => ChatAggregateRoot.start(chatUlid)).toThrow('storeName = null');
        await expect(ChatAggregateRoot.forget(chatUlid)).rejects.toMatchObject({ code: 'USAGE' });
        await expect(ChatAggregateRoot.redeliver(chatUlid)).rejects.toMatchObject({ code: 'USAGE' });

        // fromHistory() needs no instance.
        expect(ChatAggregateRoot.fromHistory(chatUlid, []).version).toBe(0);

        await ChatAggregateRoot.store(chatUlid).start(chatUlid).add('Hello').save();
        expect((await env.EVENT_STORE.getByName(chatUlid).load(chatUlid)).rows).toHaveLength(1);
        expect((await ChatAggregateRoot.store(chatUlid).load(chatUlid)).notes).toEqual(['Hello']);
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

        // Two save() calls, because one RPC call can have a maximum of 32 MiB.
        for (let save = 0; save < 2; save++) {
            for (let i = 0; i < 10; i++) {
                notes.add(`${save * 10 + i + 1}:`.padEnd(1_800_000, 'x'));
            }

            await notes.save();
        }

        const store = env.EVENT_STORE.getByName('global');
        const firstPage = await store.load(notes.ulid);
        expect(firstPage.complete).toBe(false);
        expect(firstPage.rows.map((row) => row.version)).toEqual([1, 2, 3, 4]);

        const secondPage = await store.load(notes.ulid, 4);
        expect(secondPage.rows.map((row) => row.version)).toEqual([5, 6, 7, 8]);

        // Each note starts with its number. A lost or a repeated row at a page boundary changes the list.
        const loaded = await NoteAggregateRoot.load(notes.ulid);
        expect(loaded.version).toBe(20);
        expect(loaded.notes).toHaveLength(20);
        expect(loaded.notes.map((note) => Number.parseInt(note, 10))).toEqual(Array.from({ length: 20 }, (value, index) => index + 1));

        await loaded.add('One more').save();
        expect((await NoteAggregateRoot.load(notes.ulid)).version).toBe(21);
    }, 30_000);

    it('accepts a retry of an append() after a lost response', async () => {
        const store = env.EVENT_STORE.getByName('global');
        const aggregateUlid = ulid();
        const event = { eventUlid: ulid(), version: 1, type: 'UserCreated', schemaVersion: 1, payload: '{}', metadata: null, createdAt: new Date().toISOString() };

        expect(await store.append('UserAggregateRoot', aggregateUlid, 0, [event])).toEqual({ stored: true, lastVersion: 1 });
        expect(await store.append('UserAggregateRoot', aggregateUlid, 0, [event])).toEqual({ stored: true, lastVersion: 1 });
        expect((await store.load(aggregateUlid)).rows).toHaveLength(1);

        const otherEvent = { ...event, eventUlid: ulid() };
        expect(await store.append('UserAggregateRoot', aggregateUlid, 0, [otherEvent])).toEqual({ stored: false, lastVersion: 1, storedCount: 0 });
    });

    it('stores only the rest of a batch whose first part is stored already', async () => {
        const store = env.EVENT_STORE.getByName('global');
        const aggregateUlid = ulid();
        const first = { eventUlid: ulid(), version: 1, type: 'UserCreated', schemaVersion: 1, payload: '{}', metadata: null, createdAt: new Date().toISOString() };
        const second = { ...first, eventUlid: ulid(), version: 2, type: 'UserMarkedActive' };

        await store.append('UserAggregateRoot', aggregateUlid, 0, [first]);
        expect(await store.append('UserAggregateRoot', aggregateUlid, 0, [first, second])).toEqual({ stored: true, lastVersion: 2 });
        expect((await store.load(aggregateUlid)).rows.map((row) => row.event_ulid)).toEqual([first.eventUlid, second.eventUlid]);
    });

    it('rejects a batch whose first part is not the stored event', async () => {
        const store = env.EVENT_STORE.getByName('global');
        const aggregateUlid = ulid();
        const stored = { eventUlid: ulid(), version: 1, type: 'UserCreated', schemaVersion: 1, payload: '{}', metadata: null, createdAt: new Date().toISOString() };
        const other = { ...stored, eventUlid: ulid() };
        const second = { ...stored, eventUlid: ulid(), version: 2, type: 'UserMarkedActive' };

        await store.append('UserAggregateRoot', aggregateUlid, 0, [stored]);
        expect(await store.append('UserAggregateRoot', aggregateUlid, 0, [other, second])).toEqual({ stored: false, lastVersion: 1, storedCount: 0 });
        expect((await store.load(aggregateUlid)).rows).toHaveLength(1);
    });

    it('compares all stored events of a batch, not only the last one', async () => {
        const store = env.EVENT_STORE.getByName('global');
        const aggregateUlid = ulid();
        const first = { eventUlid: ulid(), version: 1, type: 'UserCreated', schemaVersion: 1, payload: '{}', metadata: null, createdAt: new Date().toISOString() };
        const second = { ...first, eventUlid: ulid(), version: 2, type: 'UserMarkedActive' };
        const other = { ...first, eventUlid: ulid() };

        await store.append('UserAggregateRoot', aggregateUlid, 0, [first, second]);

        // The second event is the stored one, but the first event is another event.
        expect(await store.append('UserAggregateRoot', aggregateUlid, 0, [other, second])).toEqual({ stored: false, lastVersion: 2, storedCount: 0 });

        // The first event is stored, and another event is at version 2.
        expect(await store.append('UserAggregateRoot', aggregateUlid, 0, [first, { ...second, eventUlid: ulid() }]))
            .toEqual({ stored: false, lastVersion: 2, storedCount: 1 });
    });

    it('stores nothing for a load() of an unknown aggregate', async () => {
        const noteUlid = ulid();
        const name = `fresh-${noteUlid}`;
        await NoteAggregateRoot.store(name).load(noteUlid);

        const tables = await runInDurableObject(env.EVENT_STORE.getByName(name), (instance, state) =>
            state.storage.sql.exec("SELECT name FROM sqlite_master WHERE type = 'table'").toArray());
        expect(tables).toEqual([]);
    });
});
