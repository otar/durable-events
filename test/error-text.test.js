import { beforeEach, describe, expect, it } from 'vitest';
import { ConsumerError, DurableEventsError, EventConsumer, redeliver, replay, setupDurableEvents, stats, testEvent, ulid } from '../src/index.js';
import UserAggregateRoot from './fixtures/aggregates/UserAggregateRoot.js';
import UserCreated from './fixtures/events/UserCreated.js';
import UserMarkedActive from './fixtures/events/UserMarkedActive.js';

const events = import.meta.glob('./fixtures/events/*.js', { eager: true, import: 'default' });

class FailingProjection extends EventConsumer {
    handle() {
        throw new TypeError('D1_ERROR: no such table: users');
    }
}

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

describe('ConsumerError', () => {
    it('names the cause in the message, and toJSON() has the stack, the aggregate type, and the store', async () => {
        setupDurableEvents({ events, consumers: [FailingProjection] });
        const store = `errors-${ulid()}`;
        const user = UserAggregateRoot.store(store).start();

        const error = await caught(() => user.withMetadata({ ip: '192.0.2.1' }).create('otar@example.com', 'hash').save(), 'CONSUMER_FAILED');
        const log = error.toJSON();

        expect(error.message).toContain('The events are stored. Cause: TypeError: D1_ERROR: no such table: users');
        expect(log.cause).toMatchObject({ name: 'TypeError', message: 'D1_ERROR: no such table: users' });
        expect(log.cause.stack).toContain('FailingProjection');
        expect(log.event).toEqual({
            eventUlid: user.history[0].meta.eventUlid,
            type: 'UserCreated',
            aggregateType: 'UserAggregateRoot',
            aggregateUlid: user.ulid,
            store,
            version: 1,
        });
        expect(log.failures[0].event).toEqual(log.event);

        // No payload and no custom metadata.
        expect(JSON.stringify(log)).not.toContain('otar@example.com');
        expect(JSON.stringify(log)).not.toContain('192.0.2.1');
    });

    it('accepts a cause that is not an Error, also a symbol', () => {
        const event = testEvent(new UserMarkedActive());

        expect(new ConsumerError({ consumer: 'Projection', event, cause: 'down' }).message).toContain('Cause: down');
        expect(new ConsumerError({ consumer: 'Projection', event, cause: Symbol('down') }).message).toContain('Cause: Symbol(down)');
        expect(new ConsumerError({ consumer: 'Projection', event, cause: Object.create(null) }).toJSON().cause).toBe('a value of the type object');
    });
});

describe('a consumer that throws a value that is not an Error', () => {
    class Thrower extends EventConsumer {
        handle() {
            throw Object.create(null);
        }
    }

    class Fine extends EventConsumer {
        handle() {}
    }

    it('gives a ConsumerError and frees the lease, for one consumer', async () => {
        setupDurableEvents({ events, consumers: [Thrower] });
        const store = `errors-${ulid()}`;

        const error = await caught(() => UserAggregateRoot.store(store).start().create('otar@example.com', 'hash').save(), 'CONSUMER_FAILED');
        expect(error.message).toContain('Cause: a value of the type object');
        expect(await stats({ store })).toMatchObject({ pendingDeliveries: 1, stoppedDeliveries: 1 });
    });

    it('gives a ConsumerError, and the failed consumer is behind, for two consumers', async () => {
        setupDurableEvents({ events, consumers: [Fine, Thrower] });
        const store = `errors-${ulid()}`;

        await caught(() => UserAggregateRoot.store(store).start().create('otar@example.com', 'hash').save(), 'CONSUMER_FAILED');
        expect(await stats({ store })).toMatchObject({ pendingDeliveries: 0, behind: 1 });
    });

    it('gives a ConsumerError for an Error with a symbol as its message', async () => {
        class SymbolThrower extends EventConsumer {
            handle() {
                const error = new Error('down');
                error.message = Symbol('down');
                throw error;
            }
        }

        setupDurableEvents({ events, consumers: [SymbolThrower] });
        const store = `errors-${ulid()}`;

        const error = await caught(() => UserAggregateRoot.store(store).start().create('otar@example.com', 'hash').save(), 'CONSUMER_FAILED');
        expect(error.message).toContain('Cause: Error: Symbol(down)');
        expect(error.toJSON().cause).toMatchObject({ name: 'Error', message: 'Symbol(down)' });

        await caught(() => replay({ store, consumers: [SymbolThrower] }), 'CONSUMER_FAILED');
    });
});

describe('error messages for values that are not valid', () => {
    it('give USAGE, not a TypeError, for a symbol or an object without a prototype', async () => {
        setupDurableEvents({ events, consumers: [FailingProjection] });
        const bad = Symbol('bad');

        await caught(() => replay({ limit: bad }), 'USAGE');
        await caught(() => replay({ after: Object.create(null) }), 'USAGE');
        await caught(() => replay({ createdFrom: bad }), 'USAGE');
        await caught(() => replay({ createdBefore: Object.create(null) }), 'USAGE');
        await caught(() => redeliver({ limit: bad }), 'USAGE');
        await caught(() => UserAggregateRoot.history(ulid(), { after: bad }), 'USAGE');
        await caught(() => UserAggregateRoot.load(bad), 'INVALID_ULID');
        await caught(() => testEvent(new UserMarkedActive(), { version: bad }), 'USAGE');
        await caught(() => testEvent(new UserMarkedActive(), { eventUlid: bad }), 'USAGE');
        await caught(() => testEvent(new UserMarkedActive(), { createdAt: bad }), 'USAGE');
    });

    it('name the method that the code called', async () => {
        expect((await caught(() => testEvent(Object.create(null)), 'USAGE')).message).toContain('testEvent() needs an object of an event class');
        expect((await caught(() => UserAggregateRoot.fromHistory(ulid(), [Object.create(null)]), 'USAGE')).message).toContain('fromHistory() needs an object of an event class');
        expect((await caught(() => UserAggregateRoot.fromHistory(ulid(), [null]), 'USAGE')).message).toContain('fromHistory() needs an event object');
        expect((await caught(() => UserAggregateRoot.start().recordThat(Object.create(null)), 'USAGE')).message).toContain('recordThat() needs an object of an event class');
        expect((await caught(() => UserAggregateRoot.start().recordThat(new UserCreated('otar@example.com', 'hash')).recordThat(null), 'USAGE')).message).toContain('recordThat() needs an event object');
    });
});
