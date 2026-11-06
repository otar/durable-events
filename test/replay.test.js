import { runInDurableObject } from 'cloudflare:test';
import { env } from 'cloudflare:workers';
import { beforeEach, describe, expect, it } from 'vitest';
import { ConsumerError, EventConsumer, replay, setupDurableEvents, ulid } from '../src/index.js';
import NoteAggregateRoot from './fixtures/aggregates/NoteAggregateRoot.js';
import TaskListAggregateRoot from './fixtures/aggregates/TaskListAggregateRoot.js';
import UserAggregateRoot from './fixtures/aggregates/UserAggregateRoot.js';
import UserMarkedActive from './fixtures/events/UserMarkedActive.js';
import { deliveryRows, storedEvent } from './helpers.js';

const events = import.meta.glob('./fixtures/events/*.js', { eager: true, import: 'default' });

// What the consumers got, as 'Consumer Type@version'.
let seen = [];

// The metadata of each event that Recorder got.
let metas = [];

// A consumer that fails in handle() or handleAll() while this is true.
let failing = false;

const entry = (consumer, event) => `${consumer.constructor.name} ${event.meta.type}@${event.meta.version}`;

class Projection extends EventConsumer {
    handle(event) {
        seen.push(entry(this, event));
    }
}

class Recorder extends EventConsumer {
    handle(event) {
        metas.push({ ...event.meta });
    }
}

// Sends emails, thus replay() must not run it.
class Mailer extends EventConsumer {
    static replay = false;

    handle(event) {
        seen.push(entry(this, event));
    }
}

class Unlisted extends EventConsumer {
    handle(event) {
        seen.push(entry(this, event));
    }
}

class Batcher extends EventConsumer {
    handle() {
        throw new Error('handle() must not run when handleAll() exists.');
    }

    handleAll(batch) {
        seen.push(`Batcher ${batch.length}`);
    }
}

class FailsAt extends EventConsumer {
    static failVersion = 2;

    handle(event) {
        seen.push(entry(this, event));

        if (failing && event.meta.version === FailsAt.failVersion) {
            throw new Error('Consumer failure for the test.');
        }
    }
}

const storeStub = (name) => env.EVENT_STORE.getByName(name);
const newStore = () => `replay-${ulid()}`;
const added = (version, name = `task ${version}`) => storedEvent(version, 'TaskAdded', { name, priority: 'low' }, 3);

// The sequence numbers of an instance, in order.
async function sequences(name) {
    return (await storeStub(name).readAll(0, 5000)).rows.map((row) => row.sequence);
}

// 1001 events of one aggregate: one more than a page of replay().
async function seedLarge(name) {
    const batch = Array.from({ length: 1001 }, (_, index) => storedEvent(index + 1, 'TaskAdded', { name: `task ${index + 1}`, priority: 'low' }, 3));
    await storeStub(name).append('TaskListAggregateRoot', ulid(), 0, batch);
}

async function payloads(name, aggregateUlid) {
    return runInDurableObject(storeStub(name), (instance, state) =>
        state.storage.sql.exec('SELECT payload FROM events WHERE aggregate_ulid = ? ORDER BY version', aggregateUlid).toArray().map((row) => row.payload));
}

beforeEach(() => {
    seen = [];
    metas = [];
    failing = false;

    // Without consumers, a save() delivers nothing. Each test sets the consumers that it needs.
    setupDurableEvents({ events });
});

describe('replay()', () => {
    it('gives all events to all consumers in the order of storage, with their metadata', async () => {
        const name = newStore();
        const users = UserAggregateRoot.store(name);
        const user = users.start();
        const list = TaskListAggregateRoot.store(name).start();

        await user.create('otar@example.com', 'hash').save();
        await list.add('Write tests').save();
        await user.markActive().save();

        setupDurableEvents({ events, consumers: [Recorder, Projection] });
        const result = await replay({ store: name });

        const rows = (await storeStub(name).readAll(0, 100)).rows;
        expect(result).toEqual({ lastSequence: rows.at(-1).sequence, events: 3, done: true });

        const expected = [
            { aggregateType: 'UserAggregateRoot', aggregateUlid: user.ulid, version: 1, type: 'UserCreated', eventUlid: rows[0].event_ulid, store: name, custom: {} },
            { aggregateType: 'TaskListAggregateRoot', aggregateUlid: list.ulid, version: 1, type: 'TaskAdded', eventUlid: rows[1].event_ulid, store: name, custom: {} },
            { aggregateType: 'UserAggregateRoot', aggregateUlid: user.ulid, version: 2, type: 'UserMarkedActive', eventUlid: rows[2].event_ulid, store: name, custom: {} },
        ];

        expect(metas.map(({ createdAt, ...meta }) => meta)).toEqual(expected);

        // Consumer-major order is for one page: each consumer gets the whole page first.
        expect(seen).toEqual(['Projection UserCreated@1', 'Projection TaskAdded@1', 'Projection UserMarkedActive@2']);
    });

    it('gives the stored aggregate type, also if the class has a former name', async () => {
        const name = newStore();
        const listUlid = ulid();
        await storeStub(name).append('TodoListAggregateRoot', listUlid, 0, [storedEvent(1, 'TaskAdded', { name: 'Old', priority: 'low' }, 3)]);

        setupDurableEvents({ events, consumers: [Recorder] });
        await replay({ store: name });

        expect(metas.map((meta) => meta.aggregateType)).toEqual(['TodoListAggregateRoot']);
        expect(metas[0].aggregateUlid).toBe(listUlid);
    });

    it('returns the start for an instance without events', async () => {
        setupDurableEvents({ events, consumers: [Projection] });
        expect(await replay({ store: newStore() })).toEqual({ lastSequence: 0, events: 0, done: true });
        expect(await replay({ store: newStore(), after: 7 })).toEqual({ lastSequence: 7, events: 0, done: true });
        expect(seen).toEqual([]);
    });

    it('does not run a consumer with replay = false, unless the code asks for it', async () => {
        const name = newStore();
        await UserAggregateRoot.store(name).start().create('otar@example.com', 'hash').save();

        setupDurableEvents({ events, consumers: [Projection, Mailer] });
        await replay({ store: name });
        expect(seen).toEqual(['Projection UserCreated@1']);

        await expect(replay({ store: name, consumers: [Mailer] })).rejects.toMatchObject({ code: 'USAGE' });
        await expect(replay({ store: name, consumers: [Mailer] })).rejects.toThrow('replay = false');
    });

    it('runs only the consumers of the option, also a class that setupDurableEvents() does not list', async () => {
        const name = newStore();
        await UserAggregateRoot.store(name).start().create('otar@example.com', 'hash').save();

        setupDurableEvents({ events, consumers: [Projection] });
        await replay({ store: name, consumers: [Unlisted] });
        expect(seen).toEqual(['Unlisted UserCreated@1']);

        seen = [];
        await replay({ store: name, consumers: [Projection] });
        expect(seen).toEqual(['Projection UserCreated@1']);
    });

    it('rejects a consumers option that is not a list of consumer classes', async () => {
        await expect(replay({ store: newStore(), consumers: [] })).rejects.toMatchObject({ code: 'USAGE' });
        await expect(replay({ store: newStore(), consumers: Projection })).rejects.toMatchObject({ code: 'USAGE' });
        await expect(replay({ store: newStore(), consumers: [class NotAConsumer {}] })).rejects.toMatchObject({ code: 'USAGE' });
    });

    it('continues after a sequence number, and stops at the limit', async () => {
        const name = newStore();
        const list = TaskListAggregateRoot.store(name).start();

        for (const task of ['one', 'two', 'three', 'four', 'five']) {
            await list.add(task).save();
        }

        const all = await sequences(name);
        setupDurableEvents({ events, consumers: [Projection] });

        const first = await replay({ store: name, limit: 2 });
        expect(first).toEqual({ lastSequence: all[1], events: 2, done: false });
        expect(seen).toEqual(['Projection TaskAdded@1', 'Projection TaskAdded@2']);

        seen = [];
        const second = await replay({ store: name, after: first.lastSequence, limit: 2 });
        expect(second).toEqual({ lastSequence: all[3], events: 2, done: false });
        expect(seen).toEqual(['Projection TaskAdded@3', 'Projection TaskAdded@4']);

        seen = [];
        const third = await replay({ store: name, after: second.lastSequence });
        expect(third).toEqual({ lastSequence: all[4], events: 1, done: true });
        expect(seen).toEqual(['Projection TaskAdded@5']);

        seen = [];
        expect(await replay({ store: name, after: third.lastSequence })).toEqual({ lastSequence: all[4], events: 0, done: true });
        expect(seen).toEqual([]);
    });

    it('gives a consumer error the sequence to resume after', async () => {
        const name = newStore();
        const list = TaskListAggregateRoot.store(name).start();

        for (const task of ['one', 'two', 'three']) {
            await list.add(task).save();
        }

        const all = await sequences(name);
        setupDurableEvents({ events, consumers: [FailsAt] });
        failing = true;
        FailsAt.failVersion = 3;

        const error = await replay({ store: name, after: all[0] }).catch((caught) => caught);
        expect(error).toBeInstanceOf(ConsumerError);
        expect(error).toMatchObject({ code: 'CONSUMER_FAILED', consumer: 'FailsAt', resumeAfter: all[0] });
        expect(seen).toEqual(['FailsAt TaskAdded@2', 'FailsAt TaskAdded@3']);

        // The events of the failed page come again.
        failing = false;
        seen = [];
        expect(await replay({ store: name, after: error.resumeAfter })).toEqual({ lastSequence: all[2], events: 2, done: true });
        expect(seen).toEqual(['FailsAt TaskAdded@2', 'FailsAt TaskAdded@3']);
    });

    it('resumes after the last complete page when a later page fails', async () => {
        const name = newStore();
        await seedLarge(name);
        const all = await sequences(name);

        setupDurableEvents({ events, consumers: [FailsAt] });
        failing = true;
        FailsAt.failVersion = 1001;

        const error = await replay({ store: name }).catch((caught) => caught);
        expect(error).toBeInstanceOf(ConsumerError);
        expect(error.resumeAfter).toBe(all[999]);

        failing = false;
        seen = [];
        expect(await replay({ store: name, after: error.resumeAfter })).toEqual({ lastSequence: all[1000], events: 1, done: true });
        expect(seen).toEqual(['FailsAt TaskAdded@1001']);
    });

    it('gives each page to a consumer with handleAll() in one call', async () => {
        const name = newStore();
        await seedLarge(name);

        setupDurableEvents({ events, consumers: [Batcher] });
        expect(await replay({ store: name })).toMatchObject({ events: 1001 });
        expect(seen).toEqual(['Batcher 1000', 'Batcher 1']);

        seen = [];
        await replay({ store: name, limit: 10 });
        expect(seen).toEqual(['Batcher 10']);
    });

    it('does not replay the events of a forgotten aggregate', async () => {
        const name = newStore();
        const users = UserAggregateRoot.store(name);
        const gone = users.start();
        const kept = users.start();

        await gone.create('gone@example.com', 'hash').save();
        await kept.create('kept@example.com', 'hash').save();
        await gone.markActive().save();
        await users.forget(gone.ulid);

        setupDurableEvents({ events, consumers: [Recorder] });
        const result = await replay({ store: name });

        expect(result.events).toBe(1);
        expect(metas.map((meta) => meta.aggregateUlid)).toEqual([kept.ulid]);
    });

    it('runs the upcasters for stored events with an older schema version', async () => {
        const name = newStore();
        const listUlid = ulid();
        await storeStub(name).append('TaskListAggregateRoot', listUlid, 0, [
            storedEvent(1, 'TaskAdded', { title: 'Old' }, 1),
            storedEvent(2, 'TaskAdded', { title: 'Middle', priority: 'high' }, 2),
            storedEvent(3, 'TaskAdded', { name: 'New', priority: 'low' }, 3),
        ]);

        const payloadsSeen = [];

        class Payloads extends EventConsumer {
            handle(event) {
                payloadsSeen.push({ ...event });
            }
        }

        setupDurableEvents({ events, consumers: [Payloads] });
        await replay({ store: name });

        expect(payloadsSeen).toEqual([
            { name: 'Old', priority: 'normal' },
            { name: 'Middle', priority: 'high' },
            { name: 'New', priority: 'low' },
        ]);
    });

    it('rejects options that are not valid', async () => {
        setupDurableEvents({ events, consumers: [Projection] });

        await expect(replay({ store: newStore(), colour: 'red' })).rejects.toMatchObject({ code: 'USAGE' });
        await expect(replay({ store: newStore(), colour: 'red' })).rejects.toThrow('no option "colour"');
        await expect(replay({ store: newStore(), after: -1 })).rejects.toMatchObject({ code: 'USAGE' });
        await expect(replay({ store: newStore(), after: 1.5 })).rejects.toMatchObject({ code: 'USAGE' });
        await expect(replay({ store: newStore(), limit: 0 })).rejects.toMatchObject({ code: 'USAGE' });
        await expect(replay({ store: newStore(), limit: 1.5 })).rejects.toMatchObject({ code: 'USAGE' });
        await expect(replay(null)).rejects.toMatchObject({ code: 'USAGE' });

        for (const store of [null, '', 123]) {
            await expect(replay({ store })).rejects.toThrow('replay() needs "store" as a string that is not empty');
        }
    });
});

describe('forget()', () => {
    it('erases the events of an aggregate, so that load() and save() fail', async () => {
        const name = newStore();

        class ForgetUserAggregateRoot extends UserAggregateRoot {
            static storeName = name;
        }

        const user = ForgetUserAggregateRoot.start();
        await user.create('otar@example.com', 'hash').save();
        await user.markActive().save();

        // An object that load() gave before forget().
        const loaded = await ForgetUserAggregateRoot.load(user.ulid);

        expect(await ForgetUserAggregateRoot.forget(user.ulid)).toBe(2);

        await expect(ForgetUserAggregateRoot.load(user.ulid)).rejects.toMatchObject({ code: 'AGGREGATE_FORGOTTEN' });

        const sequenceBefore = (await storeStub(name).stats()).lastSequence;
        await expect(loaded.recordThat(new UserMarkedActive()).save())
            .rejects.toMatchObject({ code: 'AGGREGATE_FORGOTTEN' });
        expect((await storeStub(name).stats()).lastSequence).toBe(sequenceBefore);
        expect(await payloads(name, user.ulid)).toEqual(['{}', '{}']);

        expect(await storeStub(name).load(user.ulid)).toMatchObject({ forgotten: true });
    });

    it('calls forget() of each configured consumer with the ULID and the aggregate type', async () => {
        const name = newStore();
        const users = UserAggregateRoot.store(name);
        const user = users.start();
        await user.create('otar@example.com', 'hash').save();

        class ForgetA extends EventConsumer {
            forget(aggregateUlid, aggregateType) {
                seen.push(`ForgetA ${aggregateType} ${aggregateUlid}`);
            }
        }

        class ForgetB extends EventConsumer {
            async forget(aggregateUlid, aggregateType) {
                seen.push(`ForgetB ${aggregateType} ${aggregateUlid}`);
            }
        }

        setupDurableEvents({ events, consumers: [ForgetA, ForgetB] });
        await users.forget(user.ulid);

        expect(seen).toEqual([`ForgetA UserAggregateRoot ${user.ulid}`, `ForgetB UserAggregateRoot ${user.ulid}`]);
    });

    it('gives a ConsumerError with the failures, after all consumers ran', async () => {
        const name = newStore();
        const users = UserAggregateRoot.store(name);
        const user = users.start();
        await user.create('otar@example.com', 'hash').save();

        class BrokenForget extends EventConsumer {
            forget() {
                throw new Error('Cannot erase the data.');
            }
        }

        class LaterForget extends EventConsumer {
            forget(aggregateUlid) {
                seen.push(`LaterForget ${aggregateUlid}`);
            }
        }

        setupDurableEvents({ events, consumers: [BrokenForget, LaterForget] });
        const error = await users.forget(user.ulid).catch((caught) => caught);

        expect(error).toBeInstanceOf(ConsumerError);
        expect(error).toMatchObject({ code: 'CONSUMER_FAILED', consumer: 'BrokenForget', aggregateUlid: user.ulid });
        expect(error.failures.map((failure) => failure.consumer)).toEqual(['BrokenForget']);
        expect(error.failures[0].cause.message).toBe('Cannot erase the data.');
        expect(seen).toEqual([`LaterForget ${user.ulid}`]);

        // The event store erased the aggregate before the consumers ran.
        await expect(users.load(user.ulid)).rejects.toMatchObject({ code: 'AGGREGATE_FORGOTTEN' });
        expect(await payloads(name, user.ulid)).toEqual(['{}']);
    });

    it('rejects the wrong class and erases nothing', async () => {
        const name = newStore();
        const user = UserAggregateRoot.store(name).start();
        await user.create('otar@example.com', 'hash').save();

        await expect(TaskListAggregateRoot.store(name).forget(user.ulid)).rejects.toMatchObject({ code: 'AGGREGATE_TYPE_MISMATCH' });

        expect(await payloads(name, user.ulid)).toEqual([JSON.stringify({ email: 'otar@example.com', passwordHash: 'hash' })]);
        expect((await UserAggregateRoot.store(name).load(user.ulid)).email).toBe('otar@example.com');
    });

    it('erases the events in the instance that store() names', async () => {
        const note = NoteAggregateRoot.store(`note-${ulid()}`);
        const noteUlid = ulid();
        await note.start(noteUlid).add('Secret', ['private']).save();

        expect(await note.forget(noteUlid)).toBe(1);

        await expect(note.load(noteUlid)).rejects.toMatchObject({ code: 'AGGREGATE_FORGOTTEN' });
        expect(await NoteAggregateRoot.load(noteUlid)).toMatchObject({ version: 0 });
    });

    it('stops the redelivery of the events of the aggregate', async () => {
        const name = newStore();
        const users = UserAggregateRoot.store(name);
        const user = users.start();

        class AlwaysFails extends EventConsumer {
            handle() {
                throw new Error('Consumer failure for the test.');
            }
        }

        setupDurableEvents({ events, consumers: [AlwaysFails] });
        await expect(user.create('otar@example.com', 'hash').save()).rejects.toBeInstanceOf(ConsumerError);
        expect(await users.redeliver(user.ulid).catch(() => -1)).toBe(-1);
        expect((await deliveryRows(name)).length).toBe(1);

        await users.forget(user.ulid);

        expect(await deliveryRows(name)).toEqual([]);
        expect(await users.redeliver(user.ulid)).toBe(0);
    });
});

describe('replay() end', () => {
    it('gives an event that a save() stores while the consumers handle the last page', async () => {
        const name = newStore();
        const listUlid = ulid();
        await storeStub(name).append('TaskListAggregateRoot', listUlid, 0, [added(1), added(2)]);

        let appended = false;

        // The live save() of version 3 comes while replay() handles version 2, the last stored event.
        class SaveDuringReplay extends EventConsumer {
            async handle(event) {
                seen.push(entry(this, event));

                if (event.meta.version === 2 && !appended) {
                    appended = true;
                    await storeStub(name).append('TaskListAggregateRoot', listUlid, 2, [added(3)]);
                }
            }
        }

        const result = await replay({ store: name, consumers: [SaveDuringReplay] });

        expect(seen).toEqual(['SaveDuringReplay TaskAdded@1', 'SaveDuringReplay TaskAdded@2', 'SaveDuringReplay TaskAdded@3']);
        expect(result).toMatchObject({ events: 3, done: true });
    });

    it('reports done: false when it stops at the limit', async () => {
        const name = newStore();
        await storeStub(name).append('TaskListAggregateRoot', ulid(), 0, [added(1), added(2)]);

        expect(await replay({ store: name, consumers: [Projection], limit: 2 })).toMatchObject({ events: 2, done: false });
        const all = await sequences(name);
        expect(await replay({ store: name, consumers: [Projection], after: all[1] })).toEqual({ lastSequence: all[1], events: 0, done: true });
    });
});

describe('Consumer errors in replay()', () => {
    it('give the sequence of the failed event', async () => {
        const name = newStore();
        await storeStub(name).append('TaskListAggregateRoot', ulid(), 0, [added(1), added(2), added(3)]);
        const all = await sequences(name);

        class FailsAtTwo extends EventConsumer {
            handle(event) {
                if (event.meta.version === 2) {
                    throw new Error('Consumer failure for the test.');
                }
            }
        }

        const error = await replay({ store: name, consumers: [FailsAtTwo] }).catch((caught) => caught);

        expect(error).toBeInstanceOf(ConsumerError);
        expect(error).toMatchObject({ resumeAfter: 0, sequence: all[1] });
        expect(error.event.meta.version).toBe(2);
        expect(error.toJSON()).toMatchObject({ resumeAfter: 0, sequence: all[1] });
    });

    it('name the exact event of a consumer with handleAll()', async () => {
        const name = newStore();
        await storeStub(name).append('TaskListAggregateRoot', ulid(), 0, [added(1), added(2), added(3), added(4)]);
        const all = await sequences(name);
        const calls = [];

        class BatchFailsAtThree extends EventConsumer {
            handleAll(batch) {
                calls.push(batch.map((event) => event.meta.version));

                if (batch.some((event) => event.meta.version === 3)) {
                    throw new Error('Consumer failure for the test.');
                }
            }
        }

        const error = await replay({ store: name, consumers: [BatchFailsAtThree] }).catch((caught) => caught);

        expect(error).toBeInstanceOf(ConsumerError);
        expect(error.event.meta.version).toBe(3);
        expect(error.events.map((event) => event.meta.version)).toEqual([3]);
        expect(error.sequence).toBe(all[2]);

        // The batch, then one event for each call up to the failed event.
        expect(calls).toEqual([[1, 2, 3, 4], [1], [2], [3]]);
    });
});
