import { env } from 'cloudflare:workers';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { ConcurrencyError, ConsumerError, EventConsumer, configure, redeliver, ulid } from '../src/index.js';
import NoteAggregateRoot from './fixtures/aggregates/NoteAggregateRoot.js';
import UserAggregateRoot from './fixtures/aggregates/UserAggregateRoot.js';
import UserCreated from './fixtures/events/UserCreated.js';
import { deliveryRows, expireLeases, faultyBinding, storedEvent } from './helpers.js';

const events = import.meta.glob('./fixtures/events/*.js', { eager: true, import: 'default' });

// What the consumers got, as 'Consumer Type@version'.
let seen = [];

const entry = (consumer, event) => `${consumer.constructor.name} ${event.meta.type}@${event.meta.version}`;

class Projection extends EventConsumer {
    handle(event) {
        seen.push(entry(this, event));
    }
}

class FlakyUserAggregateRoot extends UserAggregateRoot {
    static binding = 'FLAKY_STORE';
}

beforeEach(() => {
    seen = [];
    configure({ events, consumers: [Projection] });
});

afterEach(() => {
    delete env.FLAKY_STORE;
});

describe('Delivery order', () => {
    it('gives the events of a reactor save() after the event that started it', async () => {
        class ActivationReactor extends EventConsumer {
            async handle(event) {
                seen.push(entry(this, event));

                if (event instanceof UserCreated) {
                    const user = await UserAggregateRoot.load(event.meta.aggregateUlid);
                    await user.markActive().save();
                }
            }
        }

        configure({ events, consumers: [ActivationReactor, Projection] });
        const user = UserAggregateRoot.start();
        await user.create('otar@example.com', 'hash').save();

        expect(seen).toEqual([
            'ActivationReactor UserCreated@1',
            'Projection UserCreated@1',
            'ActivationReactor UserMarkedActive@2',
            'Projection UserMarkedActive@2',
        ]);

        // After a complete delivery, the event store has no delivery row for the aggregate.
        expect((await deliveryRows('global')).filter((row) => row.aggregate_ulid === user.ulid)).toEqual([]);
    });

    it('delivers in order when a second request saves during a slow delivery', async () => {
        let release;
        const gate = new Promise((resolve) => {
            release = resolve;
        });

        let started;
        const blocked = new Promise((resolve) => {
            started = resolve;
        });

        class SlowProjection extends EventConsumer {
            async handle(event) {
                if (event instanceof UserCreated) {
                    started();
                    await gate;
                }

                seen.push(entry(this, event));
            }
        }

        configure({ events, consumers: [SlowProjection] });
        const first = UserAggregateRoot.start();
        const saving = first.create('otar@example.com', 'hash').save();
        await blocked;

        // The first save() holds the delivery lease. The second save() stores its event and returns at once.
        const second = await UserAggregateRoot.load(first.ulid);
        await second.markActive().save();
        expect(seen).toEqual([]);

        release();
        await saving;
        expect(seen).toEqual(['SlowProjection UserCreated@1', 'SlowProjection UserMarkedActive@2']);
    });

    it('delivers the events in order after a lost response', async () => {
        const { binding } = faultyBinding({ method: 'append', error: new Error('Network connection lost.'), afterStore: true });
        env.FLAKY_STORE = binding;

        const user = FlakyUserAggregateRoot.start();
        await expect(user.create('otar@example.com', 'hash').save()).rejects.toThrow('Network connection lost.');
        expect(seen).toEqual([]);

        // The lease belongs to the first object, thus this save() does not deliver.
        const other = await FlakyUserAggregateRoot.load(user.ulid);
        await other.markActive().save();
        expect(seen).toEqual([]);

        // The same object gets the lease again, and delivers both events in order.
        await user.save();
        expect(seen).toEqual(['Projection UserCreated@1', 'Projection UserMarkedActive@2']);
    });

    it('gives the stored part of a batch to the next delivery after a ConcurrencyError', async () => {
        const { binding } = faultyBinding({ method: 'append', error: new Error('Network connection lost.'), afterStore: true });
        env.FLAKY_STORE = binding;

        const user = FlakyUserAggregateRoot.start();
        await expect(user.create('otar@example.com', 'hash').save()).rejects.toThrow('Network connection lost.');
        user.markActive();

        const other = await FlakyUserAggregateRoot.load(user.ulid);
        await other.markActive().save();

        const error = await user.save().catch((caught) => caught);
        expect(error).toBeInstanceOf(ConcurrencyError);
        expect(error.storedEvents.map((event) => event.meta.version)).toEqual([1]);
        expect(error.message).toContain('The first new event is stored, and the other new events are not.');
        expect(user.unsavedEvents.map((event) => event.meta.version)).toEqual([2]);
        expect(seen).toEqual([]);

        // The ConcurrencyError freed the lease of the first object.
        expect(await FlakyUserAggregateRoot.redeliver(user.ulid)).toBe(2);
        expect(seen).toEqual(['Projection UserCreated@1', 'Projection UserMarkedActive@2']);
    });
});

describe('Deployment', () => {
    it('delivers the events without a lease when the event store still runs the code of version 0.2', async () => {
        // An event store of version 0.2 ignores the token, and its result has no delivery field.
        env.FLAKY_STORE = {
            getByName(name) {
                const stub = env.EVENT_STORE.getByName(name);

                return {
                    load: (...args) => stub.load(...args),
                    async append(aggregateType, aggregateUlid, expectedVersion, events) {
                        const { stored, lastVersion } = await stub.append(aggregateType, aggregateUlid, expectedVersion, events);
                        return { stored, lastVersion };
                    },
                };
            },
        };

        const user = FlakyUserAggregateRoot.start();
        await user.create('otar@example.com', 'hash').markActive().save();
        expect(seen).toEqual(['Projection UserCreated@1', 'Projection UserMarkedActive@2']);
        expect((await deliveryRows('global')).filter((row) => row.aggregate_ulid === user.ulid)).toEqual([]);
    });
});

describe('Recovery', () => {
    it('delivers the events of a stopped delivery after its lease expires', async () => {
        const userUlid = ulid();

        // A save() that stored an event and then stopped: it holds the lease, but it delivered nothing.
        await env.EVENT_STORE.getByName('global').append('UserAggregateRoot', userUlid, 0, [
            storedEvent(1, 'UserCreated', { email: 'otar@example.com', passwordHash: 'hash' }),
        ], { token: 'stopped' });

        const user = await UserAggregateRoot.load(userUlid);
        await user.markActive().save();
        expect(seen).toEqual([]);
        expect(await UserAggregateRoot.redeliver(userUlid)).toBe(0);

        await expireLeases('global');
        expect(await UserAggregateRoot.redeliver(userUlid)).toBe(2);
        expect(seen).toEqual(['Projection UserCreated@1', 'Projection UserMarkedActive@2']);
        expect(await UserAggregateRoot.redeliver(userUlid)).toBe(0);
    });

    it('delivers the earlier events first at the next save() after the lease expires', async () => {
        const noteUlid = ulid();
        await env.EVENT_STORE.getByName(noteUlid).append('NoteAggregateRoot', noteUlid, 0, [
            storedEvent(1, 'NoteAdded', { text: 'One', tags: [] }),
        ], { token: 'stopped' });
        await expireLeases(noteUlid);

        const notes = await NoteAggregateRoot.load(noteUlid);
        await notes.add('Two').save();
        expect(seen).toEqual(['Projection NoteAdded@1', 'Projection NoteAdded@2']);
        expect(await deliveryRows(noteUlid)).toEqual([]);
    });

    it('sweeps the aggregates of an event store instance, and continues after a consumer error', async () => {
        class FailingProjection extends EventConsumer {
            handle(event) {
                if (event.email === 'fail@example.com') {
                    throw new Error('The read model rejects this user.');
                }

                seen.push(entry(this, event));
            }
        }

        configure({ events, consumers: [FailingProjection] });
        const store = `sweep-${ulid()}`;
        const instance = env.EVENT_STORE.getByName(store);
        const good = [ulid(), ulid()];
        const bad = ulid();

        for (const [userUlid, email] of [[good[0], 'a@example.com'], [good[1], 'b@example.com'], [bad, 'fail@example.com']]) {
            await instance.append('UserAggregateRoot', userUlid, 0, [storedEvent(1, 'UserCreated', { email, passwordHash: 'hash' })], { token: 'stopped' });
        }

        await expireLeases(store);
        expect((await instance.stats()).pendingDeliveries).toBe(3);

        const result = await redeliver({ store });
        expect(result.aggregates).toBe(2);
        expect(result.events).toBe(2);
        expect(result.errors.map(({ aggregateUlid }) => aggregateUlid)).toEqual([bad]);
        expect(result.errors[0].error).toBeInstanceOf(ConsumerError);
        expect(seen).toEqual(['FailingProjection UserCreated@1', 'FailingProjection UserCreated@1']);

        // Only the aggregate with the consumer error has events to deliver.
        expect((await instance.undelivered()).map(({ aggregateUlid }) => aggregateUlid)).toEqual([bad]);
        await expect(redeliver({ store, typo: true })).rejects.toThrow('redeliver() has no option "typo"');
    });
});

describe('Consumer errors', () => {
    it('stop the delivery, and the next save() delivers the events again', async () => {
        let failing = true;
        const first = [];

        class FirstConsumer extends EventConsumer {
            handle(event) {
                first.push(`${event.meta.type}@${event.meta.version}`);
            }
        }

        class FlakyProjection extends EventConsumer {
            handle(event) {
                if (failing) {
                    throw new Error('The read model is down.');
                }

                seen.push(entry(this, event));
            }
        }

        configure({ events, consumers: [FirstConsumer, FlakyProjection] });
        const user = UserAggregateRoot.start();
        const error = await user.create('otar@example.com', 'hash').save().catch((caught) => caught);

        expect(error).toBeInstanceOf(ConsumerError);
        expect(error.consumer).toBe('FlakyProjection');
        expect(error.undelivered.map((meta) => meta.version)).toEqual([1]);
        expect(seen).toEqual([]);
        expect(first).toEqual(['UserCreated@1']);

        failing = false;
        await user.markActive().save();

        // At least one time: the first consumer gets event 1 again.
        expect(seen).toEqual(['FlakyProjection UserCreated@1', 'FlakyProjection UserMarkedActive@2']);
        expect(first).toEqual(['UserCreated@1', 'UserCreated@1', 'UserMarkedActive@2']);
    });

    it('of an independent consumer do not stop the other consumers', async () => {
        class Analytics extends EventConsumer {
            static independent = true;

            handle() {
                throw new Error('Analytics is down.');
            }
        }

        configure({ events, consumers: [Analytics, Projection] });
        const user = UserAggregateRoot.start();
        const error = await user.create('otar@example.com', 'hash').markActive().save().catch((caught) => caught);

        expect(error).toBeInstanceOf(ConsumerError);
        expect(error.consumer).toBe('Analytics');
        expect(error.failures.map((failure) => failure.consumer)).toEqual(['Analytics']);
        expect(seen).toEqual(['Projection UserCreated@1', 'Projection UserMarkedActive@2']);

        // The delivery is complete for the other consumers. Nothing is delivered again.
        expect(await UserAggregateRoot.redeliver(user.ulid)).toBe(0);
    });
});

describe('handleAll()', () => {
    it('gets the events of one delivery in one call', async () => {
        const batches = [];

        class BatchProjection extends EventConsumer {
            handleAll(events) {
                expect(Object.isFrozen(events)).toBe(true);
                batches.push(events.map((event) => event.meta.version));
            }
        }

        configure({ events, consumers: [BatchProjection, Projection] });
        await UserAggregateRoot.start().create('otar@example.com', 'hash').markActive().save();

        expect(batches).toEqual([[1, 2]]);
        expect(seen).toEqual(['Projection UserCreated@1', 'Projection UserMarkedActive@2']);
    });
});
