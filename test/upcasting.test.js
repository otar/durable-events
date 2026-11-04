import { runInDurableObject } from 'cloudflare:test';
import { env } from 'cloudflare:workers';
import { beforeEach, describe, expect, it } from 'vitest';
import { AggregateRoot, setupDurableEvents, ulid } from '../src/index.js';
import TaskListAggregateRoot from './fixtures/aggregates/TaskListAggregateRoot.js';
import TaskRemoved from './fixtures/events/TaskRemoved.js';

const globalStore = () => env.EVENT_STORE.getByName('global');

// A stored row, as an older version of the library or of an event class wrote it.
function storedEvent(version, type, payload, schemaVersion) {
    return { eventUlid: ulid(), version, type, schemaVersion, payload: JSON.stringify(payload), createdAt: new Date().toISOString() };
}

beforeEach(() => {
    setupDurableEvents({
        events: import.meta.glob('./fixtures/events/*.js', { eager: true, import: 'default' }),
    });
});

describe('Upcasters', () => {
    it('run only the missing steps for each stored event', async () => {
        const listUlid = ulid();
        await globalStore().append('TaskListAggregateRoot', listUlid, 0, [
            storedEvent(1, 'TaskAdded', { title: 'Old' }, 1),
            storedEvent(2, 'TaskAdded', { title: 'Middle', priority: 'high' }, 2),
            storedEvent(3, 'TaskAdded', { name: 'New', priority: 'low' }, 3),
        ]);

        const list = await TaskListAggregateRoot.load(listUlid);
        expect(list.tasks).toEqual([
            { name: 'Old', priority: 'normal' },
            { name: 'Middle', priority: 'high' },
            { name: 'New', priority: 'low' },
        ]);
    });

    it('keep a value that the stored event has already', async () => {
        const listUlid = ulid();
        await globalStore().append('TaskListAggregateRoot', listUlid, 0, [storedEvent(1, 'TaskAdded', { title: 'Old', priority: 'high' }, 1)]);

        expect((await TaskListAggregateRoot.load(listUlid)).tasks).toEqual([{ name: 'Old', priority: 'high' }]);
    });

    it('give the event its own copy of the result', async () => {
        const defaultTags = ['home'];

        class NoteTagged {
            static upcasters = [(payload) => ({ tags: defaultTags, ...payload })];
        }

        class NoteBookAggregateRoot extends AggregateRoot {}

        setupDurableEvents({ events: { './events/NoteTagged.js': NoteTagged } });
        const aggregateUlid = ulid();
        await globalStore().append('NoteBookAggregateRoot', aggregateUlid, 0, [storedEvent(1, 'NoteTagged', {}, 1)]);
        await NoteBookAggregateRoot.load(aggregateUlid);

        expect(Object.isFrozen(defaultTags)).toBe(false);
    });

    it('store new events with the current schema version', async () => {
        const list = await TaskListAggregateRoot.load(ulid());
        await list.add('Write tests').save();

        const [row] = (await globalStore().load(list.ulid)).rows;
        expect(row.schema_version).toBe(3);
        expect(JSON.parse(row.payload)).toEqual({ name: 'Write tests', priority: 'normal' });
    });

    it('reject a stored schema version that is higher than the class version', async () => {
        const listUlid = ulid();
        await globalStore().append('TaskListAggregateRoot', listUlid, 0, [storedEvent(1, 'TaskAdded', { name: 'New' }, 4)]);

        await expect(TaskListAggregateRoot.load(listUlid)).rejects.toThrow('Do not remove upcasters');
    });

    it('name the event if an upcaster fails', async () => {
        class BrokenEvent {
            static upcasters = [() => {
                throw new Error('The stored event has no email.');
            }];
        }

        class BrokenAggregateRoot extends AggregateRoot {}

        setupDurableEvents({ events: { './events/BrokenEvent.js': BrokenEvent } });
        const aggregateUlid = ulid();
        const stored = storedEvent(1, 'BrokenEvent', {}, 1);
        await globalStore().append('BrokenAggregateRoot', aggregateUlid, 0, [stored]);

        const error = await BrokenAggregateRoot.load(aggregateUlid).catch((caught) => caught);
        expect(error.message).toBe(`durable-events: the upcaster from version 1 to 2 of BrokenEvent failed for event ${stored.eventUlid}.`);
        expect(error.cause.message).toBe('The stored event has no email.');
    });

    it('must return a plain object', async () => {
        class BadEvent {
            static upcasters = [() => 'text'];
        }

        class BadAggregateRoot extends AggregateRoot {}

        setupDurableEvents({ events: { './events/BadEvent.js': BadEvent } });
        const aggregateUlid = ulid();
        await globalStore().append('BadAggregateRoot', aggregateUlid, 0, [storedEvent(1, 'BadEvent', {}, 1)]);

        await expect(BadAggregateRoot.load(aggregateUlid)).rejects.toThrow('must return a plain object');
    });
});

describe('Former names', () => {
    it('load stored events and aggregates with a former class name', async () => {
        const listUlid = ulid();
        await globalStore().append('TodoListAggregateRoot', listUlid, 0, [
            storedEvent(1, 'TaskAdded', { name: 'One', priority: 'normal' }, 3),
            storedEvent(2, 'TaskDeleted', { name: 'One' }, 1),
        ]);

        const list = await TaskListAggregateRoot.load(listUlid);
        expect(list.tasks).toEqual([]);
        expect(list.history[1]).toBeInstanceOf(TaskRemoved);
        expect(list.history[1].meta).toMatchObject({ type: 'TaskRemoved', aggregateType: 'TaskListAggregateRoot' });

        await list.add('Two').save();
        expect((await TaskListAggregateRoot.load(listUlid)).tasks).toEqual([{ name: 'Two', priority: 'normal' }]);
    });

    it('belong to the class itself, not to a subclass', async () => {
        class TaskArchived extends TaskRemoved {}

        const events = import.meta.glob('./fixtures/events/*.js', { eager: true, import: 'default' });
        expect(() => setupDurableEvents({ events: { ...events, './events/TaskArchived.js': TaskArchived } })).not.toThrow();

        class SpecialTaskListAggregateRoot extends TaskListAggregateRoot {}

        const listUlid = ulid();
        await globalStore().append('TodoListAggregateRoot', listUlid, 0, [storedEvent(1, 'TaskAdded', { name: 'One' }, 3)]);
        await expect(SpecialTaskListAggregateRoot.load(listUlid)).rejects.toThrow('belongs to TodoListAggregateRoot, not to SpecialTaskListAggregateRoot');
    });

    it('must be an array for an aggregate class', async () => {
        class OtherListAggregateRoot extends AggregateRoot {
            static formerNames = 'TodoListAggregateRoot';
        }

        await expect(OtherListAggregateRoot.load(ulid())).rejects.toThrow('OtherListAggregateRoot.formerNames must be an array of class names');
    });
});

describe('EventStore', () => {
    it('accepts an append() without a schema version from a caller of version 0.1', async () => {
        const listUlid = ulid();
        const { schemaVersion, ...event } = storedEvent(1, 'TaskAdded', { title: 'Old' }, 1);
        await globalStore().append('TaskListAggregateRoot', listUlid, 0, [event]);

        expect((await globalStore().load(listUlid)).rows[0].schema_version).toBe(schemaVersion);
    });

    it('adds the schema_version column to a table of version 0.1', async () => {
        const storeName = 'table-of-version-0.1';
        const listUlid = ulid();

        await runInDurableObject(env.EVENT_STORE.getByName(storeName), (instance, state) => {
            state.storage.sql.exec(`
                CREATE TABLE events (
                    sequence INTEGER PRIMARY KEY, event_ulid TEXT NOT NULL, aggregate_type TEXT NOT NULL,
                    aggregate_ulid TEXT NOT NULL, version INTEGER NOT NULL, type TEXT NOT NULL,
                    payload TEXT NOT NULL, created_at TEXT NOT NULL, UNIQUE (aggregate_ulid, version)
                )
            `);
            state.storage.sql.exec(
                'INSERT INTO events (event_ulid, aggregate_type, aggregate_ulid, version, type, payload, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)',
                ulid(), 'TaskListAggregateRoot', listUlid, 1, 'TaskAdded', JSON.stringify({ title: 'Old' }), new Date().toISOString(),
            );
        });

        const list = await TaskListAggregateRoot.store(storeName).load(listUlid);
        expect(list.tasks).toEqual([{ name: 'Old', priority: 'normal' }]);

        await list.add('New').save();
        expect((await TaskListAggregateRoot.store(storeName).load(listUlid)).version).toBe(2);
    });
});
