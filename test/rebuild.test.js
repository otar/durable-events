import { runInDurableObject } from 'cloudflare:test';
import { env } from 'cloudflare:workers';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { ConsumerError, EventConsumer, rebuild, redeliver, replay, setupDurableEvents, stats, ulid } from '../src/index.js';
import UserAggregateRoot from './fixtures/aggregates/UserAggregateRoot.js';
import { behindRows, expirePauses, faultyBinding, storedEvent } from './helpers.js';

const events = import.meta.glob('./fixtures/events/*.js', { eager: true, import: 'default' });

// What the consumers got, as 'Consumer Type@version'.
let seen = [];

// The calls of reset(), with their scope.
let resets = [];

// The calls of forget(), as 'Consumer ULID'.
let forgets = [];

// The sequence numbers at which Rebuilt fails.
const failAt = new Set();

const entry = (consumer, event) => `${consumer.constructor.name} ${event.meta.type}@${event.meta.version}`;
const storeStub = (name) => env.EVENT_STORE.getByName(name);
const newStore = () => `rebuild-${ulid()}`;

class Rebuilt extends EventConsumer {
    handle(event) {
        if (failAt.has(event.meta.version)) {
            throw new Error('Rebuilt failed.');
        }

        seen.push(entry(this, event));
    }

    reset(scope) {
        resets.push(scope);
        seen = seen.filter((item) => !item.startsWith('Rebuilt '));
    }

    forget(aggregateUlid) {
        forgets.push(`Rebuilt ${aggregateUlid}`);
    }
}

class Other extends EventConsumer {
    handle(event) {
        seen.push(entry(this, event));
    }
}

class NoReset extends EventConsumer {
    handle(event) {
        seen.push(entry(this, event));
    }
}

class Mailer extends EventConsumer {
    static replay = false;
}

const users = (name) => UserAggregateRoot.store(name);
const of = (name) => seen.filter((item) => item.startsWith(`${name} `));

beforeEach(() => {
    seen = [];
    resets = [];
    forgets = [];
    failAt.clear();
    setupDurableEvents({ events, consumers: [Rebuilt, Other, NoReset, Mailer] });
});

describe('rebuild()', () => {
    it('pauses the live deliveries of the consumer, waits, resets it one time, and gives all events in order', async () => {
        const name = newStore();
        const first = users(name).start();
        await first.create('a@example.com', 'hash').save();
        seen = [];

        expect(await rebuild({ store: name, consumer: Rebuilt, start: true, reset: true })).toEqual({ done: false, events: 0, lastSequence: 0, waiting: true });
        expect((await stats({ store: name })).rebuilding).toEqual(['Rebuilt']);

        // A live save() during the pause: the other consumers get the event, Rebuilt does not.
        await first.markActive().save();
        expect(seen).toEqual(['Other UserMarkedActive@2', 'NoReset UserMarkedActive@2']);

        // Before the wait is over, nothing runs.
        expect(await rebuild({ store: name, consumer: Rebuilt })).toMatchObject({ done: false, events: 0, waiting: true });

        await expirePauses(name);
        expect(await rebuild({ store: name, consumer: Rebuilt })).toMatchObject({ done: true, events: 2 });

        expect(resets).toEqual([{ store: name }]);
        expect(of('Rebuilt')).toEqual(['Rebuilt UserCreated@1', 'Rebuilt UserMarkedActive@2']);
        expect((await stats({ store: name })).rebuilding).toEqual([]);

        // After the rebuild, the live deliveries include Rebuilt again.
        const second = users(name).start();
        await second.create('b@example.com', 'hash').save();
        expect(of('Rebuilt')).toEqual(['Rebuilt UserCreated@1', 'Rebuilt UserMarkedActive@2', 'Rebuilt UserCreated@1']);

        // A call without a rebuild returns done.
        expect(await rebuild({ store: name, consumer: Rebuilt })).toEqual({ done: true, events: 0, lastSequence: 0 });
    });

    it('continues over many calls with a limit, and resets only in the first call', async () => {
        const name = newStore();

        for (let index = 0; index < 5; index++) {
            await users(name).start().create(`${index}@example.com`, 'hash').save();
        }

        await rebuild({ store: name, consumer: Rebuilt, start: true, reset: true });

        // A second start for a rebuild that runs changes nothing.
        await rebuild({ store: name, consumer: Rebuilt, start: true, reset: true });
        await expirePauses(name);

        expect(await rebuild({ store: name, consumer: Rebuilt, limit: 2 })).toMatchObject({ done: false, events: 2 });
        expect(await rebuild({ store: name, consumer: Rebuilt, limit: 2 })).toMatchObject({ done: false, events: 2 });
        expect(await rebuild({ store: name, consumer: Rebuilt, limit: 2 })).toMatchObject({ done: true, events: 1 });

        expect(resets).toHaveLength(1);
        expect(of('Rebuilt')).toHaveLength(5);
    });

    it('runs without reset() for start without reset', async () => {
        const name = newStore();
        await users(name).start().create('a@example.com', 'hash').save();
        seen = [];

        await rebuild({ store: name, consumer: NoReset, start: true });
        await expirePauses(name);

        expect(await rebuild({ store: name, consumer: NoReset })).toMatchObject({ done: true, events: 1 });
        expect(of('NoReset')).toEqual(['NoReset UserCreated@1']);
        expect(resets).toEqual([]);
    });

    it('refuses a second caller while the first one holds the lease', async () => {
        const name = newStore();
        await users(name).start().create('a@example.com', 'hash').save();
        await rebuild({ store: name, consumer: Rebuilt, start: true });
        await expirePauses(name);

        expect(await storeStub(name).rebuildClaim('Rebuilt', 'other-caller')).toMatchObject({ claimed: true, phase: 'pausing' });
        expect(await rebuild({ store: name, consumer: Rebuilt })).toMatchObject({ done: false, events: 0, busy: true });
    });

    it('stops at a consumer error, keeps the pause, and continues after the repair or a skip', async () => {
        const name = newStore();
        const user = users(name).start();
        await user.create('a@example.com', 'hash').markActive().save();
        await users(name).start().create('b@example.com', 'hash').save();
        const sequences = (await storeStub(name).readAll(0, 10)).rows.map((row) => row.sequence);

        await rebuild({ store: name, consumer: Rebuilt, start: true, reset: true });
        await expirePauses(name);
        failAt.add(2);

        const error = await rebuild({ store: name, consumer: Rebuilt }).catch((caught) => caught);
        expect(error).toBeInstanceOf(ConsumerError);
        expect(error).toMatchObject({ consumer: 'Rebuilt', sequence: sequences[1], resumeAfter: sequences[0] });

        // The pause stays: a live save() still leaves Rebuilt out.
        expect((await stats({ store: name })).rebuilding).toEqual(['Rebuilt']);
        seen = [];
        await users(name).start().create('c@example.com', 'hash').save();
        expect(of('Rebuilt')).toEqual([]);

        // Only the failed sequence can be skipped.
        await expect(rebuild({ store: name, consumer: Rebuilt, skip: sequences[2] })).rejects.toMatchObject({ code: 'USAGE' });

        expect(await rebuild({ store: name, consumer: Rebuilt, skip: error.sequence })).toMatchObject({ done: true, events: 2 });
        expect(of('Rebuilt')).toEqual(['Rebuilt UserCreated@1', 'Rebuilt UserCreated@1']);
        expect(resets).toHaveLength(1);
    });

    it('runs reset() again at the next call after a failed reset()', async () => {
        const name = newStore();
        await users(name).start().create('a@example.com', 'hash').save();
        let failures = 1;

        class FlakyReset extends EventConsumer {
            handle(event) {
                seen.push(entry(this, event));
            }

            reset() {
                resets.push('FlakyReset');

                if (failures-- > 0) {
                    throw new Error('The read model is down.');
                }
            }
        }

        setupDurableEvents({ events, consumers: [FlakyReset] });
        await rebuild({ store: name, consumer: FlakyReset, start: true, reset: true });
        await expirePauses(name);

        await expect(rebuild({ store: name, consumer: FlakyReset })).rejects.toThrow('The read model is down.');
        expect(await rebuild({ store: name, consumer: FlakyReset })).toMatchObject({ done: true, events: 1 });
        expect(resets).toEqual(['FlakyReset', 'FlakyReset']);
    });

    it('deletes the rows of the consumer in the table behind, and the sweep leaves a paused consumer out', async () => {
        const name = newStore();
        let failing = true;

        class Search extends EventConsumer {
            handle(event) {
                if (failing) {
                    throw new Error('Search is down.');
                }

                seen.push(entry(this, event));
            }

            reset() {}
        }

        setupDurableEvents({ events, consumers: [Other, Search] });
        await users(name).start().create('a@example.com', 'hash').save().catch(() => {});
        expect(await behindRows(name)).toHaveLength(1);

        await rebuild({ store: name, consumer: Search, start: true, reset: true });
        failing = false;

        // The sweep does not catch up a paused consumer.
        expect(await redeliver({ store: name, consumers: [Search] })).toMatchObject({ events: 0, errors: [] });
        expect(of('Search')).toEqual([]);

        await expirePauses(name);
        expect(await rebuild({ store: name, consumer: Search })).toMatchObject({ done: true, events: 1 });
        expect(await behindRows(name)).toEqual([]);
        expect(of('Search')).toEqual(['Search UserCreated@1']);
    });

    it('calls forget() of the consumer again for an aggregate that another request erased during the page', async () => {
        const name = newStore();
        const user = users(name).start();
        await user.create('a@example.com', 'hash').save();

        class Erasing extends EventConsumer {
            async handle(event) {
                seen.push(entry(this, event));

                // Another request erases the aggregate after this consumer wrote it.
                await storeStub(name).forget(event.meta.aggregateUlid);
            }

            forget(aggregateUlid) {
                forgets.push(`Erasing ${aggregateUlid}`);
            }
        }

        setupDurableEvents({ events, consumers: [Erasing] });
        await rebuild({ store: name, consumer: Erasing, start: true });
        await expirePauses(name);

        expect(await rebuild({ store: name, consumer: Erasing })).toMatchObject({ events: 1 });
        expect(forgets).toEqual([`Erasing ${user.ulid}`]);
    });

    it('makes replay() refuse a consumer that it pauses', async () => {
        const name = newStore();
        await users(name).start().create('a@example.com', 'hash').save();
        await rebuild({ store: name, consumer: Rebuilt, start: true });

        await expect(replay({ store: name, consumers: [Rebuilt] })).rejects.toMatchObject({ code: 'USAGE' });
        await expect(replay({ store: name })).rejects.toThrow('a rebuild of Rebuilt runs');
        expect(await replay({ store: name, consumers: [Other] })).toMatchObject({ events: 1, done: true });
    });

    it('rejects options that are not valid', async () => {
        class Unlisted extends EventConsumer {}

        await expect(rebuild({ consumer: Unlisted })).rejects.toMatchObject({ code: 'USAGE' });
        await expect(rebuild({ consumer: Mailer })).rejects.toThrow('static replay = false');
        await expect(rebuild({ consumer: Rebuilt, reset: true })).rejects.toThrow('only together with start: true');
        await expect(rebuild({ consumer: NoReset, start: true, reset: true })).rejects.toThrow('no reset() method');
        await expect(rebuild({ consumer: Rebuilt, limit: 0 })).rejects.toMatchObject({ code: 'USAGE' });
        await expect(rebuild({ consumer: Rebuilt, skip: 0 })).rejects.toMatchObject({ code: 'USAGE' });
        await expect(rebuild({ consumer: Rebuilt, colour: 'red' })).rejects.toMatchObject({ code: 'USAGE' });
    });
});

describe('The tables', () => {
    it('are made in one transaction at the first write', async () => {
        const name = newStore();
        await users(name).start().create('a@example.com', 'hash').save();

        const tables = await runInDurableObject(storeStub(name), (instance, state) =>
            state.storage.sql.exec("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name").toArray().map((row) => row.name));

        expect(tables).toEqual(['behind', 'deliveries', 'events', 'forgotten', 'rebuilds']);
    });
});

describe('Review fixes of rebuild()', () => {
    const reset = () => Object.assign(new Error('Durable Object reset because its code was updated.'), { durableObjectReset: true });

    afterEach(() => {
        delete env.FLAKY_STORE;
    });

    it('records the sequence of an event that cannot load, so that skip works', async () => {
        const name = newStore();
        const user = users(name).start();
        await user.create('a@example.com', 'hash').save();
        await storeStub(name).append('UserAggregateRoot', user.ulid, 1, [storedEvent(2, 'NoSuchEvent', {})]);
        await users(name).start().create('b@example.com', 'hash').save().catch(() => {});
        const sequences = (await storeStub(name).readAll(0, 10)).rows.map((row) => row.sequence);
        seen = [];

        await rebuild({ store: name, consumer: Rebuilt, start: true, reset: true });
        await expirePauses(name);

        const error = await rebuild({ store: name, consumer: Rebuilt }).catch((caught) => caught);
        expect(error.code).toBe('UNKNOWN_EVENT');
        expect(error.sequence).toBe(sequences[1]);
        expect(of('Rebuilt')).toEqual(['Rebuilt UserCreated@1']);

        expect(await rebuild({ store: name, consumer: Rebuilt, skip: error.sequence })).toMatchObject({ done: true, events: 1 });
        expect(of('Rebuilt')).toEqual(['Rebuilt UserCreated@1', 'Rebuilt UserCreated@1']);
    });

    it('keeps the list of the second forget() until forget() succeeds, and ends only after it', async () => {
        const name = newStore();
        const user = users(name).start();
        await user.create('a@example.com', 'hash').save();
        let failures = 1;

        class Erasing extends EventConsumer {
            async handle(event) {
                seen.push(entry(this, event));
                await storeStub(name).forget(event.meta.aggregateUlid);
            }

            forget(aggregateUlid, aggregateType) {
                forgets.push(`${aggregateType} ${aggregateUlid}`);

                if (failures-- > 0) {
                    throw new Error('The read model is down.');
                }
            }
        }

        setupDurableEvents({ events, consumers: [Erasing] });
        await rebuild({ store: name, consumer: Erasing, start: true });
        await expirePauses(name);

        const error = await rebuild({ store: name, consumer: Erasing }).catch((caught) => caught);
        expect(error).toBeInstanceOf(ConsumerError);
        expect(error).toMatchObject({ consumer: 'Erasing', aggregateUlid: user.ulid });
        expect((await stats({ store: name })).rebuilding).toEqual(['Erasing']);

        // The next call calls forget() again, reports it, and the rebuild ends.
        expect(await rebuild({ store: name, consumer: Erasing })).toMatchObject({ done: true, events: 0 });
        expect(forgets).toEqual([`UserAggregateRoot ${user.ulid}`, `UserAggregateRoot ${user.ulid}`]);
        expect((await stats({ store: name })).rebuilding).toEqual([]);
    });

    it('calls the second forget() also when the response of the page report is lost', async () => {
        const name = newStore();
        const first = users(name).start();
        const second = users(name).start();
        await first.create('a@example.com', 'hash').save();
        await second.create('b@example.com', 'hash').save();

        class Erasing extends EventConsumer {
            async handle(event) {
                await storeStub(name).forget(event.meta.aggregateUlid);
            }

            forget(aggregateUlid) {
                forgets.push(aggregateUlid);
            }
        }

        setupDurableEvents({ events, consumers: [Erasing] });
        await rebuild({ store: name, consumer: Erasing, start: true });
        await expirePauses(name);

        // The first call starts phase 'running' and gives the first event.
        expect(await rebuild({ store: name, consumer: Erasing, limit: 1 })).toMatchObject({ done: false, events: 1 });
        expect(forgets).toEqual([first.ulid]);

        // In the second call, the report after the page is stored, then its response is lost. callStore() sends it again.
        const { binding, calls } = faultyBinding({ method: 'rebuildAck', error: reset(), afterStore: true });
        env.FLAKY_STORE = binding;

        expect(await rebuild({ store: name, binding: 'FLAKY_STORE', consumer: Erasing })).toMatchObject({ done: true, events: 1 });
        expect(calls.rebuildAck).toBeGreaterThanOrEqual(3);
        expect(forgets).toContain(second.ulid);
        expect((await stats({ store: name })).rebuilding).toEqual([]);
    });

    it('returns done: true when the response of the last report is lost after the rebuild ended', async () => {
        const name = newStore();
        await users(name).start().create('a@example.com', 'hash').save();
        await users(name).start().create('b@example.com', 'hash').save();
        await rebuild({ store: name, consumer: NoReset, start: true });
        await expirePauses(name);
        expect(await rebuild({ store: name, consumer: NoReset, limit: 1 })).toMatchObject({ done: false, events: 1 });

        // The last report ends the rebuild, then its response is lost. The retry finds no rebuild.
        const { binding, calls } = faultyBinding({ method: 'rebuildAck', error: reset(), afterStore: true });
        env.FLAKY_STORE = binding;

        expect(await rebuild({ store: name, binding: 'FLAKY_STORE', consumer: NoReset })).toMatchObject({ done: true, events: 1 });
        expect(calls.rebuildAck).toBe(2);
        expect((await stats({ store: name })).rebuilding).toEqual([]);
    });

    it('accepts a skip again after a lost response', async () => {
        const name = newStore();
        await users(name).start().create('a@example.com', 'hash').markActive().save();
        await rebuild({ store: name, consumer: Rebuilt, start: true });
        await expirePauses(name);
        failAt.add(2);

        const error = await rebuild({ store: name, consumer: Rebuilt }).catch((caught) => caught);
        failAt.clear();

        expect(await storeStub(name).rebuildSkip('Rebuilt', error.sequence)).toEqual({ skipped: true });
        expect(await storeStub(name).rebuildSkip('Rebuilt', error.sequence)).toEqual({ skipped: true });
        expect(await rebuild({ store: name, consumer: Rebuilt, skip: error.sequence })).toMatchObject({ done: true });
    });
});
