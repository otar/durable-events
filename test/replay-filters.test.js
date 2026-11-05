import { runInDurableObject } from 'cloudflare:test';
import { env } from 'cloudflare:workers';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { ConsumerError, EventConsumer, configure, replay, ulid } from '../src/index.js';
import TaskListAggregateRoot from './fixtures/aggregates/TaskListAggregateRoot.js';
import UserAggregateRoot from './fixtures/aggregates/UserAggregateRoot.js';
import TaskAdded from './fixtures/events/TaskAdded.js';
import TaskRemoved from './fixtures/events/TaskRemoved.js';
import UserCreated from './fixtures/events/UserCreated.js';
import { storedEvent } from './helpers.js';

const events = import.meta.glob('./fixtures/events/*.js', { eager: true, import: 'default' });

// What the consumers got, as 'Consumer Type@version'.
let seen = [];

const entry = (consumer, event) => `${consumer.constructor.name} ${event.meta.type}@${event.meta.version}`;

class Projection extends EventConsumer {
    handle(event) {
        seen.push(entry(this, event));
    }
}

const storeStub = (name) => env.EVENT_STORE.getByName(name);

// A native promise for an RPC call. Without it, a rejected RPC call is also an unhandled rejection.
const settle = async (call) => await call();
const newStore = () => `filter-${ulid()}`;
const added = (version, name = `task ${version}`) => storedEvent(version, 'TaskAdded', { name, priority: 'low' }, 3);

// A stored event with a fixed createdAt.
function at(version, createdAt) {
    return { ...added(version), createdAt };
}

async function sequences(name) {
    return (await storeStub(name).readAll(0, 5000)).rows.map((row) => row.sequence);
}

beforeEach(() => {
    seen = [];
    configure({ events, consumers: [Projection] });
});

afterEach(() => {
    delete env.OLD_STORE;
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

        expect(await replay({ store: name, limit: 2 })).toMatchObject({ events: 2, done: false });
        const all = await sequences(name);
        expect(await replay({ store: name, after: all[1] })).toEqual({ lastSequence: all[1], events: 0, done: true });
    });
});

describe('replay() filters', () => {
    it('gives only the events of the types, also the stored events with a former name', async () => {
        const name = newStore();
        const listUlid = ulid();
        await storeStub(name).append('TaskListAggregateRoot', listUlid, 0, [
            added(1, 'one'),
            storedEvent(2, 'TaskDeleted', { name: 'one' }),
            added(3, 'two'),
            storedEvent(4, 'TaskRemoved', { name: 'two' }),
        ]);

        const result = await replay({ store: name, types: [TaskRemoved] });

        expect(seen).toEqual(['Projection TaskRemoved@2', 'Projection TaskRemoved@4']);
        expect(result).toMatchObject({ events: 2, done: true });
    });

    it('gives only the events of one aggregate, in version order', async () => {
        const name = newStore();
        const tasks = TaskListAggregateRoot.store(name);
        const first = tasks.start();
        const second = tasks.start();

        await first.add('a').save();
        await second.add('b').save();
        await first.add('c').save();
        await first.remove('a').save();

        const payloads = [];

        class Payloads extends EventConsumer {
            handle(event) {
                payloads.push(`${event.meta.aggregateUlid === first.ulid ? 'first' : 'second'} ${event.meta.version} ${event.name}`);
            }
        }

        expect(await replay({ store: name, consumers: [Payloads], aggregateUlid: first.ulid })).toMatchObject({ events: 3, done: true });
        expect(payloads).toEqual(['first 1 a', 'first 2 c', 'first 3 a']);
    });

    it('uses the index of aggregate and version for one aggregate', async () => {
        const name = newStore();
        await storeStub(name).append('TaskListAggregateRoot', ulid(), 0, [added(1)]);

        // The same query as readAll() with an aggregate filter.
        const plan = await runInDurableObject(storeStub(name), (instance, state) => state.storage.sql.exec(
            `EXPLAIN QUERY PLAN SELECT sequence, aggregate_ulid, event_ulid, aggregate_type, version, type, schema_version, payload, created_at
            FROM events e
            WHERE sequence > ? AND sequence <= ? AND aggregate_ulid = ?
            ORDER BY version LIMIT ?`,
            0,
            100,
            ulid(),
            10,
        ).toArray().map((row) => row.detail).join(' | '));

        expect(plan).toMatch(/USING (COVERING )?INDEX sqlite_autoindex_events_1 \(aggregate_ulid=\?/);
        expect(plan).not.toContain('TEMP B-TREE');
    });

    it('gives the events after "after" and up to "until", both bounds as sequence numbers', async () => {
        const name = newStore();
        await storeStub(name).append('TaskListAggregateRoot', ulid(), 0, [added(1), added(2), added(3), added(4)]);
        const all = await sequences(name);

        const result = await replay({ store: name, after: all[0], until: all[2] });

        expect(seen).toEqual(['Projection TaskAdded@2', 'Projection TaskAdded@3']);
        expect(result).toEqual({ lastSequence: all[2], events: 2, done: true });

        seen = [];
        expect(await replay({ store: name, after: all[2], until: all[2] })).toEqual({ lastSequence: all[2], events: 0, done: true });
        expect(seen).toEqual([]);

        // The limit and until stop at the same event.
        expect(await replay({ store: name, until: all[1], limit: 2 })).toEqual({ lastSequence: all[1], events: 2, done: true });
    });

    it('gives the events of a time range: createdFrom included, createdBefore not included', async () => {
        const name = newStore();
        await storeStub(name).append('TaskListAggregateRoot', ulid(), 0, [
            at(1, '2026-11-04T09:59:59.999Z'),
            at(2, '2026-11-04T10:00:00.000Z'),
            at(3, '2026-11-04T10:19:59.999Z'),
            at(4, '2026-11-04T10:20:00.000Z'),
        ]);

        await replay({ store: name, createdFrom: '2026-11-04T10:00:00.000Z', createdBefore: new Date('2026-11-04T10:20:00.000Z') });
        expect(seen).toEqual(['Projection TaskAdded@2', 'Projection TaskAdded@3']);

        seen = [];
        await replay({ store: name, createdFrom: '2026-11-04T10:00:00Z' });
        expect(seen).toEqual(['Projection TaskAdded@2', 'Projection TaskAdded@3', 'Projection TaskAdded@4']);

        // The same time for both bounds gives an empty range.
        seen = [];
        expect(await replay({ store: name, createdFrom: '2026-11-04T10:00:00Z', createdBefore: '2026-11-04T10:00:00Z' })).toMatchObject({ events: 0, done: true });
        expect(seen).toEqual([]);
    });

    it('combines the filters, and continues after lastSequence with the same filters', async () => {
        const name = newStore();
        const user = UserAggregateRoot.store(name).start();
        const listUlid = ulid();

        await storeStub(name).append('TaskListAggregateRoot', listUlid, 0, [added(1), added(2)]);
        await user.create('otar@example.com', 'hash').save();
        await storeStub(name).append('TaskListAggregateRoot', listUlid, 2, [added(3)]);
        seen = [];

        const first = await replay({ store: name, types: [TaskAdded], aggregateUlid: listUlid, limit: 2 });
        expect(first).toMatchObject({ events: 2, done: false });

        const second = await replay({ store: name, types: [TaskAdded], aggregateUlid: listUlid, after: first.lastSequence });
        expect(second).toMatchObject({ events: 1, done: true });
        expect(seen).toEqual(['Projection TaskAdded@1', 'Projection TaskAdded@2', 'Projection TaskAdded@3']);
    });

    it('gives nothing for a forgotten aggregate', async () => {
        const name = newStore();
        const user = UserAggregateRoot.store(name).start();
        await user.create('otar@example.com', 'hash').save();
        await UserAggregateRoot.store(name).forget(user.ulid);
        seen = [];

        expect(await replay({ store: name, aggregateUlid: user.ulid })).toMatchObject({ events: 0, done: true });
        expect(await replay({ store: name, types: [UserCreated] })).toMatchObject({ events: 0, done: true });
        expect(seen).toEqual([]);
    });

    it('rejects filters that are not valid', async () => {
        const name = newStore();

        class NotAnEvent {}

        await expect(replay({ store: name, types: [] })).rejects.toMatchObject({ code: 'USAGE' });
        await expect(replay({ store: name, types: TaskAdded })).rejects.toMatchObject({ code: 'USAGE' });
        await expect(replay({ store: name, types: [NotAnEvent] })).rejects.toMatchObject({ code: 'USAGE' });
        await expect(replay({ store: name, types: ['TaskAdded'] })).rejects.toMatchObject({ code: 'USAGE' });
        await expect(replay({ store: name, aggregateUlid: 'not-a-ulid' })).rejects.toMatchObject({ code: 'INVALID_ULID' });
        await expect(replay({ store: name, after: 5, until: 4 })).rejects.toMatchObject({ code: 'USAGE' });
        await expect(replay({ store: name, until: 1.5 })).rejects.toMatchObject({ code: 'USAGE' });
        await expect(replay({ store: name, createdFrom: 'yesterday' })).rejects.toMatchObject({ code: 'USAGE' });
        await expect(replay({ store: name, createdFrom: 1730000000000 })).rejects.toMatchObject({ code: 'USAGE' });
        await expect(replay({ store: name, createdBefore: new Date(Date.UTC(10000, 0, 1)) })).rejects.toMatchObject({ code: 'USAGE' });
        await expect(replay({ store: '' })).rejects.toMatchObject({ code: 'USAGE' });
        await expect(replay({ store: 5 })).rejects.toMatchObject({ code: 'USAGE' });
        await expect(replay({ binding: '' })).rejects.toMatchObject({ code: 'USAGE' });
        await expect(replay({ store: name, createdFrom: '2026-11-02T00:00:00Z', createdBefore: '2026-11-01T00:00:00Z' }))
            .rejects.toMatchObject({ code: 'USAGE' });
    });
});

describe('readAll() with a filter', () => {
    it('examines one window of sequences for a filter without an index, and reports where it stopped', async () => {
        const name = newStore();
        const listUlid = ulid();

        // 10,500 events that do not match, then one event that matches.
        for (let version = 1; version <= 10_500; version += 1000) {
            const size = Math.min(1000, 10_500 - version + 1);
            await storeStub(name).append('TaskListAggregateRoot', listUlid, version - 1, Array.from({ length: size }, (_, index) => added(version + index)));
        }

        await storeStub(name).append('TaskListAggregateRoot', listUlid, 10_500, [storedEvent(10_501, 'TaskRemoved', { name: 'task 1' })]);
        const [firstSequence] = await sequences(name);

        const window = await storeStub(name).readAll(firstSequence - 1, 10, { types: ['TaskRemoved'] });
        expect(window).toEqual({ rows: [], complete: false, scannedTo: firstSequence - 1 + 10_000, rebuilding: [] });

        // replay() continues over the windows and finds the event. lastSequence is the last examined sequence.
        const { lastSequence } = await storeStub(name).stats();
        expect(await replay({ store: name, types: [TaskRemoved], limit: 5 })).toEqual({ lastSequence, events: 1, done: true });
        expect(seen).toEqual(['Projection TaskRemoved@10501']);
    });

    it('stops after the last returned row when the page is full inside a window', async () => {
        const name = newStore();
        await storeStub(name).append('TaskListAggregateRoot', ulid(), 0, [added(1), added(2), added(3), added(4), added(5)]);
        const all = await sequences(name);

        const first = await storeStub(name).readAll(0, 2, { types: ['TaskAdded'] });
        expect(first.rows.map((row) => row.version)).toEqual([1, 2]);
        expect(first).toMatchObject({ complete: false, scannedTo: all[1] });

        const second = await storeStub(name).readAll(first.scannedTo, 10, { types: ['TaskAdded'] });
        expect(second.rows.map((row) => row.version)).toEqual([3, 4, 5]);
        expect(second).toMatchObject({ complete: true, scannedTo: all[4] });
    });

    it('rejects a filter that is not valid', async () => {
        const name = newStore();
        await storeStub(name).append('TaskListAggregateRoot', ulid(), 0, [added(1)]);

        for (const filter of [null, { types: [] }, { types: [1] }, { aggregateUlid: 7 }, { until: -1 }, { createdFrom: new Date() }]) {
            await expect(settle(() => storeStub(name).readAll(0, 10, filter))).rejects.toThrow(TypeError);
        }
    });
});

describe('replay() with an event store of version 0.3', () => {
    it('checks each row in the Worker, because the old event store ignores the filter', async () => {
        const name = newStore();
        const listUlid = ulid();
        await storeStub(name).append('TaskListAggregateRoot', listUlid, 0, [added(1), storedEvent(2, 'TaskRemoved', { name: 'task 1' }), added(3), added(4)]);
        const all = await sequences(name);

        // readAll() of version 0.3 has no third parameter, and its result has no scannedTo.
        env.OLD_STORE = {
            getByName(store) {
                const stub = storeStub(store);

                return {
                    async readAll(after, limit) {
                        const { rows, complete } = await stub.readAll(after, limit);
                        return { rows, complete };
                    },
                };
            },
        };

        expect(await replay({ store: name, binding: 'OLD_STORE', types: [TaskAdded], until: all[2] })).toEqual({ lastSequence: all[2], events: 2, done: true });
        expect(seen).toEqual(['Projection TaskAdded@1', 'Projection TaskAdded@3']);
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
