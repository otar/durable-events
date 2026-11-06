import { env } from 'cloudflare:workers';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { ConcurrencyError, ConsumerError, DurableEventsError, EventConsumer, listBehind, redeliver, replay, setupDurableEvents, skip, ulid } from '../src/index.js';
import NoteAggregateRoot from './fixtures/aggregates/NoteAggregateRoot.js';
import TaskListAggregateRoot from './fixtures/aggregates/TaskListAggregateRoot.js';
import UserAggregateRoot from './fixtures/aggregates/UserAggregateRoot.js';
import UserCreated from './fixtures/events/UserCreated.js';
import { deliveryRows, entry, expireLeases, faultyBinding, settle, storedEvent } from './helpers.js';

const events = import.meta.glob('./fixtures/events/*.js', { eager: true, import: 'default' });

// What the consumers got, as 'Consumer Type@version'.
let seen = [];

// The consumers of consumer() that fail while their name is in this set.
const down = new Set();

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
    down.clear();
    setupDurableEvents({ events, consumers: [Projection] });
});

afterEach(() => {
    delete env.FLAKY_STORE;
});

describe('A reactor that makes a new aggregate (README: Retries and duplicates)', () => {
    it('makes one aggregate with the ULID of the event, also when the delivery or replay() gives the event again', async () => {
        let failing = true;
        const runs = [];

        // The catch block of the README example.
        class WelcomeReactor extends EventConsumer {
            async handle(event) {
                if (!(event instanceof UserCreated)) {
                    return;
                }

                try {
                    await NoteAggregateRoot.start(event.meta.eventUlid).add('Welcome').save();
                    runs.push('made');
                } catch (error) {
                    if (error instanceof ConcurrencyError) {
                        runs.push('made already');
                    } else if (error.code === 'AGGREGATE_FORGOTTEN') {
                        runs.push('forgotten');
                    } else {
                        throw error;
                    }
                }

                // The reactor stops after its save(), for example because the Worker stops. Thus the delivery
                // stops, and the next delivery gives UserCreated again.
                if (failing) {
                    throw new Error('The reactor stopped after its save().');
                }
            }
        }

        setupDurableEvents({ events, consumers: [WelcomeReactor] });
        const store = `reactor-${ulid()}`;
        const users = UserAggregateRoot.store(store);
        const user = users.start();

        await expect(user.create('otar@example.com', 'hash').save()).rejects.toBeInstanceOf(ConsumerError);

        failing = false;
        expect(await users.redeliver(user.ulid)).toBe(1);

        const [created] = await users.history(user.ulid);
        expect(runs).toEqual(['made', 'made already']);
        expect((await NoteAggregateRoot.history(created.meta.eventUlid)).map((event) => event.text)).toEqual(['Welcome']);

        // After forget() of the new aggregate, the event again is also done, and replay() does not stop.
        await NoteAggregateRoot.forget(created.meta.eventUlid);
        expect(await replay({ store, consumers: [WelcomeReactor] })).toMatchObject({ events: 1 });
        expect(runs).toEqual(['made', 'made already', 'forgotten']);
    });
});

describe('Consumers that you add later', () => {
    it('do not get the events of a save() without consumers', async () => {
        setupDurableEvents({ events });
        const user = UserAggregateRoot.start();
        await user.create('otar@example.com', 'hash').save();

        setupDurableEvents({ events, consumers: [Projection] });
        await user.markActive().save();

        expect(seen).toEqual(['Projection UserMarkedActive@2']);
        expect(await UserAggregateRoot.redeliver(user.ulid)).toBe(0);
    });

    it('get a batch that a try without consumers stored, at the retry of the same object', async () => {
        const { binding } = faultyBinding({ method: 'append', error: new Error('Network connection lost.'), afterStore: true });
        env.FLAKY_STORE = binding;
        setupDurableEvents({ events });

        const user = FlakyUserAggregateRoot.start();
        await expect(user.create('otar@example.com', 'hash').save()).rejects.toThrow('Network connection lost.');

        // The event store has the batch, but no delivery row. The retry with a token delivers the batch.
        setupDurableEvents({ events, consumers: [Projection] });
        await user.save();

        expect(seen).toEqual(['Projection UserCreated@1']);
    });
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

        setupDurableEvents({ events, consumers: [ActivationReactor, Projection] });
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

        setupDurableEvents({ events, consumers: [SlowProjection] });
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

describe('redeliver()', () => {
    it('gives a rejected promise for a ULID that is not valid, not a sync error', async () => {
        const result = UserAggregateRoot.redeliver('not-a-ulid');
        expect(typeof result.then).toBe('function');
        await expect(result).rejects.toMatchObject({ code: 'INVALID_ULID' });
        await expect(UserAggregateRoot.store('tenant-1').redeliver('not-a-ulid')).rejects.toMatchObject({ code: 'INVALID_ULID' });
    });

    it('checks the limit before it calls the event store', async () => {
        for (const limit of [0, -1, 1.5, '5']) {
            const error = await redeliver({ store: `limit-${ulid()}`, limit }).catch((caught) => caught);
            expect(error).toBeInstanceOf(DurableEventsError);
            expect(error.code).toBe('USAGE');
        }
    });

    it('needs consumers, and keeps the events to deliver without them', async () => {
        const store = `no-consumers-${ulid()}`;
        const userUlid = ulid();
        await env.EVENT_STORE.getByName(store).append('UserAggregateRoot', userUlid, 0, [
            storedEvent(1, 'UserCreated', { email: 'otar@example.com', passwordHash: 'hash' }),
        ], { token: 'stopped' });
        await expireLeases(store);

        setupDurableEvents({ events });
        await expect(redeliver({ store })).rejects.toMatchObject({ code: 'USAGE' });
        await expect(UserAggregateRoot.store(store).redeliver(userUlid)).rejects.toMatchObject({ code: 'USAGE' });
        expect(await deliveryRows(store)).toHaveLength(1);

        setupDurableEvents({ events, consumers: [Projection] });
        expect(await UserAggregateRoot.store(store).redeliver(userUlid)).toBe(1);
        expect(seen).toEqual(['Projection UserCreated@1']);
    });

    it('of a class checks the aggregate type, and frees the lease after the error', async () => {
        const store = `type-check-${ulid()}`;
        const noteUlid = ulid();
        await env.EVENT_STORE.getByName(store).append('NoteAggregateRoot', noteUlid, 0, [
            storedEvent(1, 'NoteAdded', { text: 'One', tags: [] }),
        ], { token: 'stopped' });
        await expireLeases(store);

        const error = await UserAggregateRoot.store(store).redeliver(noteUlid).catch((caught) => caught);
        expect(error.code).toBe('AGGREGATE_TYPE_MISMATCH');
        expect(seen).toEqual([]);

        expect(await NoteAggregateRoot.store(store).redeliver(noteUlid)).toBe(1);
        expect(seen).toEqual(['Projection NoteAdded@1']);
    });
});

describe('forget() during a delivery', () => {
    it('stops the delivery in this isolate: the later consumers do not get the events', async () => {
        const log = [];

        class Forgetter extends EventConsumer {
            async handle(event) {
                log.push(`Forgetter ${event.meta.type}@${event.meta.version}`);

                if (event instanceof UserCreated) {
                    await UserAggregateRoot.forget(event.meta.aggregateUlid);
                }
            }
        }

        class ReadModel extends EventConsumer {
            handle(event) {
                log.push(`ReadModel ${event.meta.type}@${event.meta.version} ${event.email}`);
            }

            forget() {
                log.push('ReadModel forget');
            }
        }

        setupDurableEvents({ events, consumers: [Forgetter, ReadModel] });
        const user = UserAggregateRoot.start();
        await user.create('secret@example.com', 'hash').markActive().save();

        expect(log).toEqual(['Forgetter UserCreated@1', 'ReadModel forget']);
        expect((await deliveryRows('global')).filter((row) => row.aggregate_ulid === user.ulid)).toEqual([]);
        await expect(UserAggregateRoot.load(user.ulid)).rejects.toMatchObject({ code: 'AGGREGATE_FORGOTTEN' });
    });

    it('waits for a delivery in another request, then calls forget() of the consumers', async () => {
        const log = [];

        class ReadModel extends EventConsumer {
            forget() {
                log.push('forget');
            }
        }

        setupDurableEvents({ events, consumers: [ReadModel] });
        const userUlid = ulid();
        const store = env.EVENT_STORE.getByName('global');

        // Another request stored the event, and it delivers the event now: it holds the lease.
        await store.append('UserAggregateRoot', userUlid, 0, [
            storedEvent(1, 'UserCreated', { email: 'otar@example.com', passwordHash: 'hash' }),
        ], { token: 'other-request' });

        let done = false;
        const forgetting = UserAggregateRoot.forget(userUlid).then((count) => {
            done = true;
            return count;
        });

        await scheduler.wait(600);
        expect(done).toBe(false);
        expect(log).toEqual([]);

        // The other request ends its delivery round. Its ack() finds the aggregate forgotten.
        expect(await store.ack(userUlid, 'other-request', 1)).toEqual({ owned: false, rows: [] });
        expect(await forgetting).toBe(1);
        expect(log).toEqual(['forget']);
        expect((await deliveryRows('global')).filter((row) => row.aggregate_ulid === userUlid)).toEqual([]);
    });

    it('reports a failed forget() of a consumer with no event', async () => {
        class BrokenEraser extends EventConsumer {
            forget() {
                throw new Error('The read model is down.');
            }
        }

        setupDurableEvents({ events, consumers: [BrokenEraser, Projection] });
        const user = UserAggregateRoot.start();
        await user.create('otar@example.com', 'hash').save();

        const error = await UserAggregateRoot.forget(user.ulid).catch((caught) => caught);
        expect(error).toBeInstanceOf(ConsumerError);
        expect(error.event).toBeNull();
        expect(error.failures[0].event).toBeNull();
        expect(error.toJSON().failures[0]).toMatchObject({ consumer: 'BrokenEraser', event: null });
    });
});

describe('Delivery pages', () => {
    it('gives a backlog in pages of 100 events', async () => {
        const batches = [];

        class BatchProjection extends EventConsumer {
            handleAll(events) {
                batches.push(events.length);
            }
        }

        setupDurableEvents({ events, consumers: [BatchProjection] });
        const noteUlid = ulid();
        const backlog = Array.from({ length: 250 }, (value, index) => storedEvent(index + 1, 'NoteAdded', { text: `${index + 1}`, tags: [] }));
        await env.EVENT_STORE.getByName('global').append('NoteAggregateRoot', noteUlid, 0, backlog, { token: 'stopped' });
        await expireLeases('global');

        expect(await NoteAggregateRoot.redeliver(noteUlid)).toBe(250);
        expect(batches).toEqual([100, 100, 50]);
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
        await env.EVENT_STORE.getByName('global').append('NoteAggregateRoot', noteUlid, 0, [
            storedEvent(1, 'NoteAdded', { text: 'One', tags: [] }),
        ], { token: 'stopped' });
        await expireLeases('global');

        const notes = await NoteAggregateRoot.load(noteUlid);
        await notes.add('Two').save();
        expect(seen).toEqual(['Projection NoteAdded@1', 'Projection NoteAdded@2']);
        expect((await deliveryRows('global')).filter((row) => row.aggregate_ulid === noteUlid)).toEqual([]);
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

        setupDurableEvents({ events, consumers: [FailingProjection] });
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

        for (const value of [null, '', 123]) {
            await expect(redeliver({ store: value })).rejects.toThrow('redeliver() needs "store" as a string that is not empty');
        }
    });
});

describe('Consumer errors', () => {
    it('stop the delivery for all consumers just before the failed event, and give the events again to all consumers after the repair', async () => {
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

        setupDurableEvents({ events, consumers: [FirstConsumer, FlakyProjection] });
        const user = UserAggregateRoot.start();
        const error = await user.create('otar@example.com', 'hash').save().catch((caught) => caught);

        expect(error).toBeInstanceOf(ConsumerError);
        expect(error.consumer).toBe('FlakyProjection');
        expect(error.undelivered.map((meta) => meta.version)).toEqual([1]);
        expect(seen).toEqual([]);
        expect(first).toEqual(['UserCreated@1']);

        // The next save() starts again at the failed event. The consumer still fails, thus the delivery stops again.
        const again = await user.markActive().save().catch((caught) => caught);
        expect(again).toBeInstanceOf(ConsumerError);
        expect(again.undelivered.map((meta) => meta.version)).toEqual([1, 2]);
        expect(seen).toEqual([]);
        expect(first).toEqual(['UserCreated@1', 'UserCreated@1', 'UserMarkedActive@2']);

        // After the repair, redeliver() gives the events from the failed event to all consumers again, in order.
        failing = false;
        expect(await UserAggregateRoot.redeliver(user.ulid)).toBe(2);
        expect(seen).toEqual(['FlakyProjection UserCreated@1', 'FlakyProjection UserMarkedActive@2']);
        expect(first).toEqual(['UserCreated@1', 'UserCreated@1', 'UserMarkedActive@2', 'UserCreated@1', 'UserMarkedActive@2']);
        expect(await UserAggregateRoot.redeliver(user.ulid)).toBe(0);
    });

    it('stop the delivery for all consumers when each consumer of the round fails, as in version 0.3', async () => {
        let failing = true;

        class OnlyProjection extends EventConsumer {
            handle(event) {
                if (failing) {
                    throw new Error('The read model is down.');
                }

                seen.push(entry(this, event));
            }
        }

        setupDurableEvents({ events, consumers: [OnlyProjection] });
        const user = UserAggregateRoot.start();
        const error = await user.create('otar@example.com', 'hash').save().catch((caught) => caught);

        expect(error).toBeInstanceOf(ConsumerError);
        expect(error.undelivered.map((meta) => meta.version)).toEqual([1]);

        failing = false;
        await user.markActive().save();
        expect(seen).toEqual(['OnlyProjection UserCreated@1', 'OnlyProjection UserMarkedActive@2']);
    });
});

describe('Stopped deliveries', () => {
    const Listing = consumer('Listing');
    const Search = consumer('Search');

    beforeEach(() => {
        setupDurableEvents({ events, consumers: [Listing, Search] });
    });

    it('lists a stopped delivery with the failed event and the error, without payloads', async () => {
        const store = `stopped-${ulid()}`;
        down.add('Search');
        const user = UserAggregateRoot.store(store).start();
        await user.create('otar@example.com', 'hash').save().catch(() => {});

        const { rows, next } = await listBehind({ store });
        const sequence = (await env.EVENT_STORE.getByName(store).readAll(0, 10)).rows[0].sequence;

        expect(next).toBe(null);
        expect(rows).toEqual([{
            aggregateUlid: user.ulid,
            aggregateType: 'UserAggregateRoot',
            position: 0,
            failedVersion: 1,
            eventUlid: expect.any(String),
            type: 'UserCreated',
            sequence,
            failedAt: expect.any(String),
            error: { name: 'Error', message: 'Search: Search is down.' },
        }]);
        expect(JSON.stringify(rows)).not.toContain('otar@example.com');
    });

    it('lists the stopped deliveries in the order of the aggregate ULID, and pages with next', async () => {
        const store = `stopped-${ulid()}`;
        down.add('Listing');
        const first = UserAggregateRoot.store(store).start();
        await first.create('a@example.com', 'hash').save().catch(() => {});
        down.delete('Listing');
        down.add('Search');
        const second = UserAggregateRoot.store(store).start();
        await second.create('b@example.com', 'hash').save().catch(() => {});

        const messages = { [first.ulid]: 'Listing: Listing is down.', [second.ulid]: 'Search: Search is down.' };
        const [low, high] = [first.ulid, second.ulid].sort();

        const page1 = await listBehind({ store, limit: 1 });
        expect(page1.rows).toMatchObject([{ aggregateUlid: low, failedVersion: 1, error: { name: 'Error', message: messages[low] } }]);
        expect(page1.next).toBe(low);

        const page2 = await listBehind({ store, limit: 1, after: page1.next });
        expect(page2.rows).toMatchObject([{ aggregateUlid: high, failedVersion: 1, error: { name: 'Error', message: messages[high] } }]);
        expect(page2.next).toBe(null);

        await expect(listBehind({ store, after: 'not a cursor' })).rejects.toMatchObject({ code: 'USAGE' });
    });

    it('skips the failed event of a stopped delivery for all consumers', async () => {
        const store = `stopped-${ulid()}`;
        down.add('Listing');
        down.add('Search');
        const user = UserAggregateRoot.store(store).start();
        await user.create('otar@example.com', 'hash').markActive().save().catch(() => {});
        down.clear();

        await expect(skip({ store, aggregateUlid: user.ulid, version: 2 })).rejects.toMatchObject({ code: 'USAGE' });

        // A delivery lease of another token blocks the skip.
        expect(await env.EVENT_STORE.getByName(store).claim(user.ulid, 'other')).toMatchObject({ claimed: true });
        expect(await skip({ store, aggregateUlid: user.ulid, version: 1 })).toEqual({ skipped: false, position: 0, busy: true });
        await expireLeases(store);

        expect(await skip({ store, aggregateUlid: user.ulid, version: 1 })).toEqual({ skipped: true, position: 1 });

        // A retry after a lost response.
        expect(await skip({ store, aggregateUlid: user.ulid, version: 1 })).toEqual({ skipped: false, position: 1 });

        expect(await UserAggregateRoot.store(store).redeliver(user.ulid)).toBe(1);
        expect(seen).toEqual(['Listing UserMarkedActive@2', 'Search UserMarkedActive@2']);
    });

    it('rejects options of skip() that are not valid', async () => {
        await expect(skip({ aggregateUlid: 'x', version: 1 })).rejects.toMatchObject({ code: 'INVALID_ULID' });
        await expect(skip({ aggregateUlid: ulid(), version: 0 })).rejects.toMatchObject({ code: 'USAGE' });
        expect(await skip({ store: `stopped-${ulid()}`, aggregateUlid: ulid(), version: 1 })).toEqual({ skipped: false, position: null });
    });

    it('rejects a report of ack() that is not valid', async () => {
        const store = env.EVENT_STORE.getByName(`stopped-${ulid()}`);

        for (const report of ['x', { error: 'x' }]) {
            await expect(settle(() => store.ack(ulid(), 't', 1, false, report))).rejects.toThrow(TypeError);
        }
    });

    it('make redeliver() of the wrong class change nothing', async () => {
        const store = `stopped-${ulid()}`;
        down.add('Search');
        const user = UserAggregateRoot.store(store).start();
        await user.create('otar@example.com', 'hash').save().catch(() => {});
        const before = await deliveryRows(store);

        await expect(TaskListAggregateRoot.store(store).redeliver(user.ulid)).rejects.toMatchObject({ code: 'AGGREGATE_TYPE_MISMATCH' });
        expect(await deliveryRows(store)).toEqual(before);
    });

    it('move the cursor of a stopped delivery to just before the first failed event', async () => {
        const store = `stopped-${ulid()}`;
        const ListingAt2 = consumer('ListingAt2', new Set([2]));
        const SearchAt3 = consumer('SearchAt3', new Set([3]));
        setupDurableEvents({ events, consumers: [ListingAt2, SearchAt3] });

        const listUlid = await backlog(store, 3);
        const { errors } = await redeliver({ store });

        // Both consumers failed: the delivery stops at version 2, the first failed event.
        expect(errors[0].error.undelivered.map((meta) => meta.version)).toEqual([2, 3]);
        expect(await deliveryRows(store)).toMatchObject([{ aggregate_ulid: listUlid, delivered: 1 }]);
        expect((await listBehind({ store })).rows).toMatchObject([{ failedVersion: 2, type: 'TaskAdded' }]);
    });

    it('stop a delivery just before an event that cannot load, and let skip() skip exactly that event', async () => {
        const store = `stopped-${ulid()}`;
        const instance = env.EVENT_STORE.getByName(store);
        const listUlid = await backlog(store, 1);
        await instance.append('TaskListAggregateRoot', listUlid, 1, [storedEvent(2, 'NoSuchEvent', {})]);
        await instance.append('TaskListAggregateRoot', listUlid, 2, [storedEvent(3, 'TaskAdded', { name: 't3', priority: 'low' }, 3)]);
        await expireLeases(store);

        const { errors } = await redeliver({ store });
        expect(errors[0].error.code).toBe('UNKNOWN_EVENT');
        expect(seen).toEqual(['Listing TaskAdded@1', 'Search TaskAdded@1']);

        const [row] = (await listBehind({ store })).rows;
        expect(row).toMatchObject({ failedVersion: 2, type: 'NoSuchEvent' });

        expect(await skip({ store, aggregateUlid: listUlid, version: 2 })).toEqual({ skipped: true, position: 2 });
        expect(await TaskListAggregateRoot.store(store).redeliver(listUlid)).toBe(1);
        expect(seen).toEqual(['Listing TaskAdded@1', 'Search TaskAdded@1', 'Listing TaskAdded@3', 'Search TaskAdded@3']);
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

        setupDurableEvents({ events, consumers: [BatchProjection, Projection] });
        await UserAggregateRoot.start().create('otar@example.com', 'hash').markActive().save();

        expect(batches).toEqual([[1, 2]]);
        expect(seen).toEqual(['Projection UserCreated@1', 'Projection UserMarkedActive@2']);
    });

    it('finds the failed event: after a failed call, it gives one event for each call', async () => {
        const batches = [];

        class BatchFailsAtTwo extends EventConsumer {
            handleAll(events) {
                batches.push(events.map((event) => event.meta.version));

                if (events.some((event) => event.meta.version === 2)) {
                    throw new Error('Consumer failure for the test.');
                }
            }
        }

        setupDurableEvents({ events, consumers: [BatchFailsAtTwo] });
        const error = await UserAggregateRoot.start().create('otar@example.com', 'hash').markActive().save().catch((caught) => caught);

        expect(error).toBeInstanceOf(ConsumerError);
        expect(error.event.meta.version).toBe(2);
        expect(error.events.map((event) => event.meta.version)).toEqual([2]);
        expect(batches).toEqual([[1, 2], [1], [2]]);
    });

    it('keeps the error of the batch when forget() erases the aggregate during the call', async () => {
        // The second consumer cannot erase its data. The ConsumerError of forget() is the signal to call forget() again.
        class Audit extends EventConsumer {
            forget() {
                throw new Error('Audit cannot erase the data.');
            }
        }

        class EraseAll extends EventConsumer {
            async handleAll(events) {
                if (events.some((event) => event.meta.type === 'UserMarkedActive')) {
                    await UserAggregateRoot.forget(events[0].meta.aggregateUlid);
                }
            }
        }

        setupDurableEvents({ events, consumers: [EraseAll, Audit] });
        const error = await UserAggregateRoot.start().create('otar@example.com', 'hash').markActive().save().catch((caught) => caught);

        expect(error).toBeInstanceOf(ConsumerError);
        expect(error.consumer).toBe('EraseAll');
        expect(error.cause).toBeInstanceOf(ConsumerError);
        expect(error.cause.consumer).toBe('Audit');
        expect(error.events.map((event) => event.meta.version)).toEqual([1, 2]);
    });

    it('has all events when each call with one event succeeds after a failed call', async () => {
        let failed = false;
        const batches = [];

        class BatchFailsOnce extends EventConsumer {
            handleAll(events) {
                batches.push(events.map((event) => event.meta.version));

                if (!failed) {
                    failed = true;
                    throw new Error('A short failure for the test.');
                }
            }
        }

        setupDurableEvents({ events, consumers: [BatchFailsOnce, Projection] });
        await UserAggregateRoot.start().create('otar@example.com', 'hash').markActive().save();

        expect(batches).toEqual([[1, 2], [1], [2]]);
        expect(seen).toEqual(['Projection UserCreated@1', 'Projection UserMarkedActive@2']);
    });
});

// A consumer that fails while its name is in down, or for one version in failVersions.
function consumer(name, failVersions = new Set()) {
    return {
        [name]: class extends EventConsumer {
            handle(event) {
                if (down.has(name) || failVersions.has(event.meta.version)) {
                    throw new Error(`${name} is down.`);
                }

                seen.push(entry(this, event));
            }
        },
    }[name];
}

// Appends a backlog of TaskAdded events that a stopped call holds, as after a crash. Returns the ULID.
async function backlog(store, count, from = 1) {
    const listUlid = ulid();
    const added = Array.from({ length: count }, (_, index) => storedEvent(from + index, 'TaskAdded', { name: `t${from + index}`, priority: 'low' }, 3));
    await env.EVENT_STORE.getByName(store).append('TaskListAggregateRoot', listUlid, from - 1, added, { token: 'stopped' });
    await expireLeases(store);
    return listUlid;
}
