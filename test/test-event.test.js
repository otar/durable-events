import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { AggregateRoot, DurableEventsError, EventConsumer, isUlid, setupDurableEvents, testEvent, ulid } from '../src/index.js';
import UserAggregateRoot from './fixtures/aggregates/UserAggregateRoot.js';
import UserCreated from './fixtures/events/UserCreated.js';
import UserMarkedActive from './fixtures/events/UserMarkedActive.js';

const events = import.meta.glob('./fixtures/events/*.js', { eager: true, import: 'default' });

beforeEach(() => {
    setupDurableEvents({ events });
});

afterEach(() => {
    vi.useRealTimers();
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

// A read model in memory with the version guard of the README.
class UserProjection extends EventConsumer {
    rows = new Map();

    handle(event) {
        const { aggregateUlid, version } = event.meta;
        const row = this.rows.get(aggregateUlid);

        if (row && row.version >= version) {
            return;
        }

        if (event instanceof UserCreated) {
            this.rows.set(aggregateUlid, { email: event.email, active: false, version });
        } else if (event instanceof UserMarkedActive) {
            this.rows.set(aggregateUlid, { ...row, active: true, version });
        }
    }
}

// A trial can end only 14 days after its start. The rule reads the time of the first event.
class TrialAggregateRoot extends AggregateRoot {
    startedAt = null;

    end() {
        if (Date.now() - Date.parse(this.startedAt) < 14 * 24 * 60 * 60 * 1000) {
            throw new Error('The trial runs for 14 days.');
        }

        return this.recordThat(new UserMarkedActive());
    }

    applyEvents(event) {
        if (event instanceof UserCreated) {
            this.startedAt = event.meta.createdAt;
        }
    }
}

describe('testEvent()', () => {
    it('makes the frozen event that a consumer gets, with default meta values', () => {
        const event = testEvent(new UserCreated('otar@example.com', 'hash'));

        expect(event).toBeInstanceOf(UserCreated);
        expect(Object.isFrozen(event)).toBe(true);
        expect({ ...event }).toEqual({ email: 'otar@example.com', passwordHash: 'hash' });
        expect(event.meta).toMatchObject({ type: 'UserCreated', aggregateType: 'TestAggregateRoot', store: 'global', version: 1, custom: {} });
        expect(isUlid(event.meta.eventUlid)).toBe(true);
        expect(isUlid(event.meta.aggregateUlid)).toBe(true);
        expect(Number.isNaN(Date.parse(event.meta.createdAt))).toBe(false);
    });

    it('uses the given meta values, and does not change the event object of your code', () => {
        const original = new UserCreated('otar@example.com', 'hash');
        const meta = {
            eventUlid: ulid(),
            aggregateType: 'UserAggregateRoot',
            aggregateUlid: ulid(),
            store: 'tenant-1',
            version: 3,
            createdAt: '2026-01-01T00:00:00.000Z',
            custom: { actorUlid: 'actor-1' },
        };

        const event = testEvent(original, meta);

        expect(event.meta).toEqual({ ...meta, type: 'UserCreated' });
        expect(Object.isFrozen(event.meta.custom)).toBe(true);
        expect(Object.hasOwn(original, 'meta')).toBe(false);
        expect(Object.isFrozen(original)).toBe(false);
    });

    it('takes the time of vi.setSystemTime()', () => {
        vi.useFakeTimers();
        vi.setSystemTime(new Date('2026-03-01T12:00:00.000Z'));

        expect(testEvent(new UserMarkedActive()).meta.createdAt).toBe('2026-03-01T12:00:00.000Z');
    });

    it('lets a test give events to a consumer in any order', () => {
        const projection = new UserProjection();
        const aggregateUlid = ulid();

        projection.handle(testEvent(new UserCreated('otar@example.com', 'hash'), { aggregateUlid, version: 1 }));
        projection.handle(testEvent(new UserMarkedActive(), { aggregateUlid, version: 2 }));

        // The same event again, after a newer event: the version guard changes nothing.
        projection.handle(testEvent(new UserCreated('otar@example.com', 'hash'), { aggregateUlid, version: 1 }));

        expect(projection.rows.get(aggregateUlid)).toEqual({ email: 'otar@example.com', active: true, version: 2 });
    });

    it('checks its arguments', async () => {
        class OtherEvent {}

        await caught(() => testEvent(null), 'USAGE');
        await caught(() => testEvent(new UserMarkedActive(), 'meta'), 'USAGE');
        await caught(() => testEvent(new UserMarkedActive(), { type: 'UserCreated' }), 'USAGE');
        await caught(() => testEvent(new OtherEvent()), 'USAGE');

        for (const meta of [
            { eventUlid: 'x' },
            { aggregateUlid: 'x' },
            { aggregateType: '' },
            { store: '' },
            { version: 0 },
            { version: 1.5 },
            { createdAt: 'yesterday' },
            { createdAt: 42 },
            { createdAt: 'March 1, 2026' },
            { createdAt: '2026-02-30T00:00:00.000Z' },
            { createdAt: '2026-01-01T00:00:00Z' },
            { custom: [] },
            { custom: { at: new Date() } },
            { eventUlid: null },
            { store: null },
            { version: null },
            { createdAt: null },
            { custom: null },
        ]) {
            await caught(() => testEvent(new UserMarkedActive(), meta), 'USAGE');
        }

        await caught(() => testEvent(new UserMarkedActive(), []), 'USAGE');

        const error = await caught(() => testEvent(new UserMarkedActive(), { typo: 1 }), 'USAGE');
        expect(error.message).toContain('"typo"');
    });
});

describe('fromHistory() with events that have meta', () => {
    it('keeps eventUlid, store, createdAt, and custom, and sets the aggregate and the versions', () => {
        const aggregateUlid = ulid();
        const created = testEvent(new UserCreated('otar@example.com', 'hash'), {
            aggregateType: 'OtherAggregateRoot',
            aggregateUlid: ulid(),
            store: 'tenant-1',
            version: 7,
            createdAt: '2026-01-01T00:00:00.000Z',
            custom: { actorUlid: 'actor-1' },
        });

        const user = UserAggregateRoot.fromHistory(aggregateUlid, [created, new UserMarkedActive()]);
        const [first, second] = user.history;

        expect(first.meta).toEqual({
            eventUlid: created.meta.eventUlid,
            type: 'UserCreated',
            aggregateType: 'UserAggregateRoot',
            aggregateUlid,
            store: 'tenant-1',
            version: 1,
            createdAt: '2026-01-01T00:00:00.000Z',
            custom: { actorUlid: 'actor-1' },
        });

        expect(second.meta).toMatchObject({ type: 'UserMarkedActive', aggregateUlid, store: 'global', version: 2, custom: {} });
        expect(user.version).toBe(2);
        expect(user.active).toBe(true);
        expect(user.unsavedEvents).toEqual([]);
    });

    it('accepts the items of unsavedEvents of another aggregate', () => {
        const source = UserAggregateRoot.start().create('otar@example.com', 'hash').markActive();
        const copy = UserAggregateRoot.fromHistory(ulid(), source.unsavedEvents);

        expect(copy.email).toBe('otar@example.com');
        expect(copy.active).toBe(true);
        expect(copy.history.map((event) => event.meta.eventUlid)).toEqual(source.unsavedEvents.map((event) => event.meta.eventUlid));
    });

    it('tests a rule with time: createdAt of a given event, and vi.setSystemTime()', () => {
        const history = [testEvent(new UserCreated('otar@example.com', 'hash'), { createdAt: '2026-01-01T00:00:00.000Z' })];

        vi.useFakeTimers();
        vi.setSystemTime(new Date('2026-01-10T00:00:00.000Z'));
        expect(() => TrialAggregateRoot.fromHistory(ulid(), history).end()).toThrow('The trial runs for 14 days.');

        vi.setSystemTime(new Date('2026-01-20T00:00:00.000Z'));
        const trial = TrialAggregateRoot.fromHistory(ulid(), history).end();
        expect(trial.unsavedEvents).toHaveLength(1);
        expect(trial.unsavedEvents[0].meta.createdAt).toBe('2026-01-20T00:00:00.000Z');
    });

    it('does not keep the meta of an object that the library did not make', () => {
        const forged = Object.defineProperty(new UserMarkedActive(), 'meta', { value: { eventUlid: ulid(), store: 'tenant-1' } });

        expect(() => UserAggregateRoot.fromHistory(ulid(), [new UserCreated('otar@example.com', 'hash'), forged])).toThrow('"meta" is reserved');
    });

    it('rejects an object with an event as its prototype', () => {
        const prototype = testEvent(new UserCreated('otar@example.com', 'hash'));

        expect(() => UserAggregateRoot.fromHistory(ulid(), [Object.create(prototype)])).toThrow('has another object as its prototype');
        expect(() => testEvent(Object.create(new UserCreated('otar@example.com', 'hash')))).toThrow('has another object as its prototype');
    });

    it('still rejects an event from the library in recordThat()', () => {
        const user = UserAggregateRoot.fromHistory(ulid(), []);

        expect(() => user.recordThat(testEvent(new UserMarkedActive()))).toThrow('"meta" is reserved');
    });
});
