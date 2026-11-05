import { env } from 'cloudflare:workers';
import { beforeEach, describe, expect, it } from 'vitest';
import { AggregateRoot, DurableEventsError, setupDurableEvents, ulid } from '../src/index.js';
import NoteAggregateRoot from './fixtures/aggregates/NoteAggregateRoot.js';
import TaskListAggregateRoot from './fixtures/aggregates/TaskListAggregateRoot.js';
import UserAggregateRoot from './fixtures/aggregates/UserAggregateRoot.js';
import TaskAdded from './fixtures/events/TaskAdded.js';
import UserCreated from './fixtures/events/UserCreated.js';
import UserMarkedActive from './fixtures/events/UserMarkedActive.js';
import { storedEvent } from './helpers.js';

const events = import.meta.glob('./fixtures/events/*.js', { eager: true, import: 'default' });
const stub = (name) => env.EVENT_STORE.getByName(name);
const newStore = () => `history-${ulid()}`;

beforeEach(() => {
    setupDurableEvents({ events });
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

describe('AggregateRoot.history()', () => {
    it('returns the stored events as a frozen array, in version order, with meta', async () => {
        const name = newStore();
        const users = UserAggregateRoot.store(name);
        const user = users.start();

        await user.withMetadata({ actorUlid: 'actor-1' }).create('otar@example.com', 'hash').markActive().save();

        const history = await users.history(user.ulid);

        expect(Object.isFrozen(history)).toBe(true);
        expect(history).toHaveLength(2);
        expect(history[0]).toBeInstanceOf(UserCreated);
        expect(history[1]).toBeInstanceOf(UserMarkedActive);
        expect(history[0].email).toBe('otar@example.com');
        expect(Object.isFrozen(history[0])).toBe(true);
        expect(history[0].meta).toEqual({ ...user.history[0].meta });
        expect(history[1].meta).toMatchObject({
            eventUlid: user.history[1].meta.eventUlid,
            type: 'UserMarkedActive',
            aggregateType: 'UserAggregateRoot',
            aggregateUlid: user.ulid,
            store: name,
            version: 2,
            custom: { actorUlid: 'actor-1' },
        });
    });

    it('selects the versions with after and until', async () => {
        const name = newStore();
        const lists = TaskListAggregateRoot.store(name);
        const list = lists.start();

        for (const task of ['a', 'b', 'c', 'd', 'e']) {
            list.add(task);
        }

        await list.save();

        const versions = async (options) => (await lists.history(list.ulid, options)).map((event) => event.meta.version);

        expect(await versions({ after: 1, until: 3 })).toEqual([2, 3]);
        expect(await versions({ after: 3 })).toEqual([4, 5]);
        expect(await versions({ until: 2 })).toEqual([1, 2]);
        expect(await versions({ after: 5 })).toEqual([]);
        expect(await versions({ after: 3, until: 2 })).toEqual([]);
        expect(await versions({})).toEqual([1, 2, 3, 4, 5]);
    });

    it('returns an empty array for an unknown ULID, and stores nothing', async () => {
        const name = newStore();
        const history = await UserAggregateRoot.store(name).history(ulid());

        expect(history).toEqual([]);
        expect(Object.isFrozen(history)).toBe(true);
        expect((await stub(name).stats()).lastSequence).toBe(0);
    });

    it('uses the default event store of the class', async () => {
        const notes = NoteAggregateRoot.start();
        await notes.add('Buy milk').save();

        const history = await NoteAggregateRoot.history(notes.ulid);
        expect(history.map((event) => event.text)).toEqual(['Buy milk']);
        expect(history[0].meta.store).toBe(notes.ulid);
    });

    it('runs the upcasters, and reads the events of a former aggregate name', async () => {
        const name = newStore();
        const listUlid = ulid();

        await stub(name).append('TodoListAggregateRoot', listUlid, 0, [storedEvent(1, 'TaskAdded', { title: 'Old task' }, 1)]);

        const [event] = await TaskListAggregateRoot.store(name).history(listUlid);
        expect(event).toBeInstanceOf(TaskAdded);
        expect({ ...event }).toEqual({ name: 'Old task', priority: 'normal' });
        expect(event.meta.aggregateType).toBe('TaskListAggregateRoot');
    });

    it('reads all pages of a large aggregate', async () => {
        const notes = NoteAggregateRoot.start();

        // One page has 4 of these events. One RPC call can have a maximum of 32 MiB.
        for (let i = 0; i < 9; i++) {
            notes.add(`${i + 1}:`.padEnd(1_800_000, 'x'));

            if (i % 4 === 3) {
                await notes.save();
            }
        }

        await notes.save();

        const all = await NoteAggregateRoot.history(notes.ulid);
        expect(all.map((event) => Number.parseInt(event.text, 10))).toEqual([1, 2, 3, 4, 5, 6, 7, 8, 9]);

        const part = await NoteAggregateRoot.history(notes.ulid, { after: 2, until: 8 });
        expect(part.map((event) => event.meta.version)).toEqual([3, 4, 5, 6, 7, 8]);
    }, 30_000);

    it('throws for a forgotten aggregate, and for an aggregate of another class', async () => {
        const name = newStore();
        const users = UserAggregateRoot.store(name);
        const user = users.start();
        const other = users.start();

        await user.create('otar@example.com', 'hash').save();
        await other.create('other@example.com', 'hash').save();
        await users.forget(user.ulid);

        await caught(() => users.history(user.ulid), 'AGGREGATE_FORGOTTEN');
        await caught(() => TaskListAggregateRoot.store(name).history(other.ulid), 'AGGREGATE_TYPE_MISMATCH');
    });

    it('checks its arguments', async () => {
        const users = UserAggregateRoot.store(newStore());

        await caught(() => users.history('not a ULID'), 'INVALID_ULID');
        await caught(() => users.history(ulid(), null), 'USAGE');
        await caught(() => users.history(ulid(), { limit: 5 }), 'USAGE');

        for (const value of [-1, 1.5, '2', Number.POSITIVE_INFINITY]) {
            await caught(() => users.history(ulid(), { after: value }), 'USAGE');
            await caught(() => users.history(ulid(), { until: value }), 'USAGE');
        }

        await caught(() => AggregateRoot.history(ulid()), 'USAGE');
    });
});

describe('fromHistory() with the events of history()', () => {
    it('gives the state at an earlier version, with the stored meta', async () => {
        const name = newStore();
        const users = UserAggregateRoot.store(name);
        const user = users.start();

        await user.withMetadata({ actorUlid: 'actor-1' }).create('otar@example.com', 'hash').markActive().save();

        const before = UserAggregateRoot.fromHistory(user.ulid, await users.history(user.ulid, { until: 1 }));

        expect(before.version).toBe(1);
        expect(before.email).toBe('otar@example.com');
        expect(before.active).toBe(false);
        expect(before.history[0].meta).toEqual({ ...user.history[0].meta });
        await caught(() => before.save(), 'USAGE');
    });
});
