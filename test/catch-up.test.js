import { runInDurableObject } from 'cloudflare:test';
import { env } from 'cloudflare:workers';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { ConsumerError, EventConsumer, configure, listBehind, rebuild, redeliver, skip, stats, ulid } from '../src/index.js';
import UserAggregateRoot from './fixtures/aggregates/UserAggregateRoot.js';
import TaskListAggregateRoot from './fixtures/aggregates/TaskListAggregateRoot.js';
import { behindRows, deliveryRows, expireLeases, expireRetries, storedEvent } from './helpers.js';

const events = import.meta.glob('./fixtures/events/*.js', { eager: true, import: 'default' });

// What the consumers got, as 'Consumer Type@version'.
let seen = [];

// The consumers that fail while their name is in this set.
const down = new Set();

const entry = (consumer, event) => `${consumer.constructor.name} ${event.meta.type}@${event.meta.version}`;
const storeStub = (name) => env.EVENT_STORE.getByName(name);

// A native promise for an RPC call. Without it, a rejected RPC call is also an unhandled rejection.
const settle = async (call) => await call();
const newStore = () => `behind-${ulid()}`;

// A consumer that fails while it is down, or for one version in failVersions.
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

const Projection = consumer('Projection');
const Search = consumer('Search');

// An aggregate class for each instance name.
function users(name) {
    return UserAggregateRoot.store(name);
}

const of = (name) => seen.filter((item) => item.startsWith(`${name} `));

beforeEach(() => {
    seen = [];
    down.clear();
    configure({ events, consumers: [Projection, Search] });
});

afterEach(() => {
    delete env.OLD_STORE;
});

describe('A failed consumer', () => {
    it('gets a row with its position, and the other consumers continue', async () => {
        const name = newStore();
        down.add('Search');
        const user = users(name).start();

        const error = await user.create('otar@example.com', 'hash').markActive().save().catch((caught) => caught);

        expect(error).toBeInstanceOf(ConsumerError);
        expect(error.consumer).toBe('Search');
        expect(of('Projection')).toEqual(['Projection UserCreated@1', 'Projection UserMarkedActive@2']);
        expect(await deliveryRows(name)).toEqual([]);

        const [row] = await behindRows(name);
        expect(row).toMatchObject({ aggregate_ulid: user.ulid, consumer: 'Search', position: 0, attempts: 1, lease: null });
        expect(JSON.parse(row.error)).toEqual({ name: 'Error', message: 'Search is down.' });
        expect(row.retry_at).toBeGreaterThan(Date.now() + 50_000);
    });

    it('is left out of the next deliveries of the aggregate until its catch-up', async () => {
        const name = newStore();
        down.add('Search');
        const user = users(name).start();
        await user.create('otar@example.com', 'hash').save().catch(() => {});

        down.delete('Search');
        await user.markActive().save();

        expect(of('Search')).toEqual([]);
        expect(of('Projection')).toEqual(['Projection UserCreated@1', 'Projection UserMarkedActive@2']);

        // Another aggregate is not affected.
        await users(name).start().create('b@example.com', 'hash').save();
        expect(of('Search')).toEqual(['Search UserCreated@1']);
    });

    it('fails at the exact event, also in the middle of a batch', async () => {
        const name = newStore();
        const Picky = consumer('Picky', new Set([2]));
        configure({ events, consumers: [Projection, Picky] });

        const user = users(name).start();
        await user.create('otar@example.com', 'hash').markActive().save().catch(() => {});

        expect(of('Picky')).toEqual(['Picky UserCreated@1']);
        expect(await behindRows(name)).toMatchObject([{ consumer: 'Picky', position: 1 }]);
    });
});

describe('The catch-up', () => {
    it('runs in the cron redeliver() after the wait, and gives only the failed consumer its events', async () => {
        const name = newStore();
        down.add('Search');
        const user = users(name).start();
        await user.create('otar@example.com', 'hash').markActive().save().catch(() => {});
        down.delete('Search');

        // Before the wait: nothing.
        expect(await redeliver({ store: name })).toEqual({ aggregates: 0, events: 0, errors: [] });
        expect(of('Search')).toEqual([]);

        await expireRetries(name);
        expect(await redeliver({ store: name })).toEqual({ aggregates: 1, events: 2, errors: [] });

        expect(of('Search')).toEqual(['Search UserCreated@1', 'Search UserMarkedActive@2']);
        expect(of('Projection')).toEqual(['Projection UserCreated@1', 'Projection UserMarkedActive@2']);
        expect(await behindRows(name)).toEqual([]);
    });

    it('runs at once with the option consumers, without the wait', async () => {
        const name = newStore();
        down.add('Search');
        await users(name).start().create('otar@example.com', 'hash').save().catch(() => {});
        down.delete('Search');

        expect(await redeliver({ store: name, consumers: [Search] })).toMatchObject({ events: 1, errors: [] });
        expect(of('Search')).toEqual(['Search UserCreated@1']);
        await expect(redeliver({ store: name, consumers: [class Unknown extends EventConsumer {}] })).rejects.toMatchObject({ code: 'USAGE' });
    });

    it('runs after a later save() of the aggregate, after the wait', async () => {
        const name = newStore();
        down.add('Search');
        const user = users(name).start();
        await user.create('otar@example.com', 'hash').save().catch(() => {});
        down.delete('Search');

        await expireRetries(name);
        await user.markActive().save();

        // The catch-up runs after the response, in waitUntil().
        await vi.waitFor(() => expect(of('Search')).toEqual(['Search UserCreated@1', 'Search UserMarkedActive@2']));
        await vi.waitFor(async () => expect(await behindRows(name)).toEqual([]));
    });

    it('moves the retry time after a failure: 1 minute, doubled each time', async () => {
        const name = newStore();
        down.add('Search');
        const user = users(name).start();
        await user.create('otar@example.com', 'hash').save().catch(() => {});

        await expireRetries(name);
        const before = Date.now();
        const result = await redeliver({ store: name });

        expect(result.errors).toHaveLength(1);
        expect(result.errors[0]).toMatchObject({ aggregateUlid: user.ulid, consumer: 'Search' });
        expect(result.errors[0].error).toBeInstanceOf(ConsumerError);

        const [row] = await behindRows(name);
        expect(row.attempts).toBe(2);
        expect(row.retry_at).toBeGreaterThanOrEqual(before + 120_000);
        expect(row.lease).toBe(null);
    });

    it('stops the other catch-ups of a consumer in the same sweep after a failure', async () => {
        const name = newStore();
        down.add('Search');
        await users(name).start().create('a@example.com', 'hash').save().catch(() => {});
        await users(name).start().create('b@example.com', 'hash').save().catch(() => {});
        await expireRetries(name);

        const result = await redeliver({ store: name });
        expect(result.errors).toHaveLength(1);

        // With the option consumers, each row gets its try.
        await expireRetries(name);
        expect((await redeliver({ store: name, consumers: [Search] })).errors).toHaveLength(2);
    });

    it('stops at the delivery cursor, and finishes only when no delivery runs', async () => {
        const name = newStore();
        down.add('Search');
        const user = users(name).start();
        await user.create('otar@example.com', 'hash').save().catch(() => {});
        down.delete('Search');

        // Another request stores version 2 and holds the lease, but it did not deliver yet.
        await storeStub(name).append('UserAggregateRoot', user.ulid, 1, [storedEvent(2, 'UserMarkedActive', {})], { token: 'other' });

        expect(await redeliver({ store: name, consumers: [Search] })).toMatchObject({ events: 1 });
        expect(of('Search')).toEqual(['Search UserCreated@1']);

        // Search passed the event of its last error, thus the row has no error any more.
        expect(await behindRows(name)).toMatchObject([{ consumer: 'Search', position: 1, error: null }]);

        // Version 2 did not go to the other consumers yet, and Search did not fail at it.
        expect(await skip({ store: name, consumer: Search, aggregateUlid: user.ulid, version: 2 })).toEqual({ skipped: false, position: 1, busy: true });

        // The other request does not report. After its lease expires, the delivery goes on without Search.
        await expireLeases(name);
        expect(await redeliver({ store: name })).toMatchObject({ errors: [] });
        expect(of('Projection')).toEqual(['Projection UserCreated@1', 'Projection UserMarkedActive@2']);
        expect(of('Search')).toEqual(['Search UserCreated@1', 'Search UserMarkedActive@2']);
        expect(await behindRows(name)).toEqual([]);
    });

    it('records an event that cannot load, with the wait', async () => {
        const name = newStore();
        down.add('Search');
        const userUlid = ulid();
        await storeStub(name).append('UserAggregateRoot', userUlid, 0, [storedEvent(1, 'UserCreated', { email: 'a@example.com', passwordHash: 'h' })], { token: 'mine' });
        await storeStub(name).ack(userUlid, 'mine', 1, false, { behind: [{ consumer: 'Search', position: 0, error: { name: 'Error', message: 'down' } }] });
        await storeStub(name).append('UserAggregateRoot', userUlid, 1, [storedEvent(2, 'NoSuchEvent', {})]);
        down.delete('Search');

        const result = await redeliver({ store: name, consumers: [Search] });
        expect(result.errors[0].error.code).toBe('UNKNOWN_EVENT');

        // The consumer gets the readable event before the bad event. The row shows the bad event as failed.
        expect(of('Search')).toEqual(['Search UserCreated@1']);
        expect(await behindRows(name)).toMatchObject([{ consumer: 'Search', position: 1, attempts: 1 }]);
        expect((await listBehind({ store: name, consumer: Search })).rows).toMatchObject([{ failedVersion: 2, type: 'NoSuchEvent' }]);
    });
});

describe('ack()', () => {
    it('writes the rows of the failed consumers only when the cursor moves, thus a retry writes nothing more', async () => {
        const name = newStore();
        const aggregateUlid = ulid();
        await storeStub(name).append('UserAggregateRoot', aggregateUlid, 0, [storedEvent(1, 'UserCreated', { email: 'a@example.com', passwordHash: 'h' })], { token: 't' });

        const report = { behind: [{ consumer: 'Search', position: 0, error: { name: 'Error', message: 'down' } }] };
        expect(await storeStub(name).ack(aggregateUlid, 't', 1, false, report)).toMatchObject({ owned: true, rows: [], behind: ['Search'], due: [] });
        expect(await behindRows(name)).toHaveLength(1);

        // The delivery row is gone, thus the retry does not own the lease, and it writes nothing.
        expect(await storeStub(name).ack(aggregateUlid, 't', 1, false, report)).toMatchObject({ owned: false, behind: ['Search'] });
        expect(await behindRows(name)).toHaveLength(1);
    });

    it('rejects a report that is not valid', async () => {
        const name = newStore();

        for (const report of ['x', { behind: 'x' }, { behind: [{ consumer: '', position: 0 }] }, { behind: [{ consumer: 'A', position: -1 }] }, { error: 'x' }]) {
            await expect(settle(() => storeStub(name).ack(ulid(), 't', 1, false, report))).rejects.toThrow(TypeError);
        }
    });
});

describe('listBehind()', () => {
    it('lists the consumers that are behind, with the failed event and the error, without payloads', async () => {
        const name = newStore();
        down.add('Search');
        const user = users(name).start();
        await user.create('otar@example.com', 'hash').save().catch(() => {});

        const { rows, next } = await listBehind({ store: name });
        const sequence = (await storeStub(name).readAll(0, 10)).rows[0].sequence;

        expect(next).toBe(null);
        expect(rows).toEqual([{
            consumer: 'Search',
            aggregateUlid: user.ulid,
            aggregateType: 'UserAggregateRoot',
            position: 0,
            failedVersion: 1,
            eventUlid: expect.any(String),
            type: 'UserCreated',
            sequence,
            attempts: 1,
            retryAt: expect.any(String),
            since: expect.any(String),
            failedAt: expect.any(String),
            error: { name: 'Error', message: 'Search is down.' },
        }]);
        expect(JSON.stringify(rows)).not.toContain('otar@example.com');
    });

    it('lists a stopped delivery with consumer null, and pages with next', async () => {
        const name = newStore();
        down.add('Projection');
        down.add('Search');
        const first = users(name).start();
        await first.create('a@example.com', 'hash').save().catch(() => {});
        down.delete('Projection');
        const second = users(name).start();
        await second.create('b@example.com', 'hash').save().catch(() => {});

        const page1 = await listBehind({ store: name, limit: 1 });
        expect(page1.rows).toMatchObject([{ consumer: null, aggregateUlid: first.ulid, failedVersion: 1, attempts: null, error: { name: 'Error', message: 'Projection: Projection is down.' } }]);
        expect(page1.next).not.toBe(null);

        const page2 = await listBehind({ store: name, limit: 1, after: page1.next });
        expect(page2.rows).toMatchObject([{ consumer: 'Search', aggregateUlid: second.ulid }]);
        expect(page2.next).toBe(null);

        expect((await listBehind({ store: name, consumer: Search })).rows).toHaveLength(1);
        expect((await listBehind({ store: name, consumer: 'Projection' })).rows).toHaveLength(0);
        await expect(listBehind({ store: name, after: 'not a cursor' })).rejects.toMatchObject({ code: 'USAGE' });
    });
});

describe('skip()', () => {
    it('skips exactly the failed event of a consumer, and the catch-up continues after it', async () => {
        const name = newStore();
        const Picky = consumer('Picky', new Set([1]));
        configure({ events, consumers: [Projection, Picky] });
        const user = users(name).start();
        await user.create('otar@example.com', 'hash').markActive().save().catch(() => {});

        await expect(skip({ store: name, consumer: Picky, aggregateUlid: user.ulid, version: 2 })).rejects.toMatchObject({ code: 'USAGE' });

        expect(await skip({ store: name, consumer: Picky, aggregateUlid: user.ulid, version: 1 })).toEqual({ skipped: true, position: 1 });

        // A retry after a lost response.
        expect(await skip({ store: name, consumer: Picky, aggregateUlid: user.ulid, version: 1 })).toEqual({ skipped: false, position: 1 });

        expect(await UserAggregateRoot.store(name).redeliver(user.ulid)).toBe(1);
        expect(of('Picky')).toEqual(['Picky UserMarkedActive@2']);
        expect(await behindRows(name)).toEqual([]);
    });

    it('refuses while a catch-up holds the lease', async () => {
        const name = newStore();
        down.add('Search');
        const user = users(name).start();
        await user.create('otar@example.com', 'hash').save().catch(() => {});
        await storeStub(name).claimBehind(user.ulid, 'Search', 'other', true);

        expect(await skip({ store: name, consumer: 'Search', aggregateUlid: user.ulid, version: 1 })).toEqual({ skipped: false, position: 0, busy: true });
    });

    it('skips the failed event of a stopped delivery for all consumers', async () => {
        const name = newStore();
        down.add('Projection');
        down.add('Search');
        const user = users(name).start();
        await user.create('otar@example.com', 'hash').markActive().save().catch(() => {});
        down.clear();

        expect(await skip({ store: name, aggregateUlid: user.ulid, version: 1 })).toEqual({ skipped: true, position: 1 });
        expect(await UserAggregateRoot.store(name).redeliver(user.ulid)).toBe(1);
        expect(seen).toEqual(['Projection UserMarkedActive@2', 'Search UserMarkedActive@2']);
    });

    it('rejects options that are not valid', async () => {
        await expect(skip({ aggregateUlid: 'x', version: 1 })).rejects.toMatchObject({ code: 'INVALID_ULID' });
        await expect(skip({ aggregateUlid: ulid(), version: 0 })).rejects.toMatchObject({ code: 'USAGE' });
        await expect(skip({ aggregateUlid: ulid(), version: 1, consumer: 5 })).rejects.toMatchObject({ code: 'USAGE' });
        expect(await skip({ store: newStore(), aggregateUlid: ulid(), version: 1 })).toEqual({ skipped: false, position: null });
    });
});

describe('forget()', () => {
    it('deletes the rows of the consumers that are behind', async () => {
        const name = newStore();
        down.add('Search');
        const user = users(name).start();
        await user.create('otar@example.com', 'hash').save().catch(() => {});

        await users(name).forget(user.ulid);

        expect(await behindRows(name)).toEqual([]);
        expect((await stats({ store: name })).behind).toBe(0);
    });

    it('waits for a catch-up in another request', async () => {
        const name = newStore();
        down.add('Search');
        const user = users(name).start();
        await user.create('otar@example.com', 'hash').save().catch(() => {});

        // Another request runs the catch-up of Search now.
        const claim = await storeStub(name).claimBehind(user.ulid, 'Search', 'other-request', true);
        expect(claim).toMatchObject({ claimed: true, position: 0 });

        let finished = false;
        const forgetting = users(name).forget(user.ulid).then((count) => {
            finished = true;
            return count;
        });

        await scheduler.wait(600);
        expect(finished).toBe(false);

        // The other request reports. The event store sees the forgotten aggregate and deletes the row.
        expect(await storeStub(name).ackBehind(user.ulid, 'Search', 'other-request', 1)).toEqual({ owned: false, rows: [] });
        expect(await forgetting).toBe(1);
        expect(await behindRows(name)).toEqual([]);
    });
});

describe('stats()', () => {
    it('counts the consumers that are behind, with the time of the oldest failure', async () => {
        const name = newStore();
        down.add('Search');
        await users(name).start().create('otar@example.com', 'hash').save().catch(() => {});

        const result = await stats({ store: name });
        expect(result).toMatchObject({ behind: 1, pendingDeliveries: 0 });
        expect(Date.parse(result.oldestBehindSince)).toBeLessThanOrEqual(Date.now());
    });
});

describe('configure()', () => {
    it('rejects two consumers with the same class name, and a consumer without a name', () => {
        const First = consumer('Same');
        const Second = consumer('Same');
        const Anonymous = [class extends EventConsumer {}][0];

        expect(() => configure({ events, consumers: [First, Second] })).toThrow('the same class name Same');
        expect(() => configure({ events, consumers: [Anonymous] })).toThrow('needs a class name');
    });
});

describe('An event store of version 0.3', () => {
    it('stops the delivery for all consumers when one consumer fails, because it has no table behind', async () => {
        const name = newStore();

        // The results of version 0.3 have no behind and no due.
        env.OLD_STORE = {
            getByName(store) {
                const stub = storeStub(store);

                return new Proxy({}, {
                    get(target, method) {
                        if (method === 'then') {
                            return undefined;
                        }

                        return async (...args) => {
                            const { behind, due, ...result } = await stub[method](...args);
                            return result;
                        };
                    },
                });
            },
        };

        class OldUserAggregateRoot extends UserAggregateRoot {
            static binding = 'OLD_STORE';
            static storeName = name;
            static formerNames = ['UserAggregateRoot'];
        }

        down.add('Search');
        const error = await OldUserAggregateRoot.start().create('otar@example.com', 'hash').save().catch((caught) => caught);

        expect(error).toBeInstanceOf(ConsumerError);
        expect(error.undelivered.map((meta) => meta.version)).toEqual([1]);
        expect(await behindRows(name)).toEqual([]);
        expect(await deliveryRows(name)).toHaveLength(1);
    });
});

describe('The table behind', () => {
    it('is made in an event store that has the tables of version 0.3', async () => {
        const name = newStore();

        await runInDurableObject(storeStub(name), (instance, state) => {
            state.storage.sql.exec(`CREATE TABLE events (sequence INTEGER PRIMARY KEY, event_ulid TEXT NOT NULL, aggregate_type TEXT NOT NULL,
                aggregate_ulid TEXT NOT NULL, version INTEGER NOT NULL, type TEXT NOT NULL, schema_version INTEGER NOT NULL DEFAULT 1,
                payload TEXT NOT NULL, created_at TEXT NOT NULL, UNIQUE (aggregate_ulid, version))`);
            state.storage.sql.exec(`CREATE TABLE deliveries (aggregate_ulid TEXT PRIMARY KEY, delivered INTEGER NOT NULL, lease TEXT,
                lease_until INTEGER NOT NULL DEFAULT 0) WITHOUT ROWID`);
            state.storage.sql.exec('CREATE TABLE forgotten (aggregate_ulid TEXT PRIMARY KEY, forgotten_at TEXT NOT NULL) WITHOUT ROWID');
            state.storage.sql.exec("INSERT INTO deliveries VALUES ('01JC0000000000000000000000', 0, NULL, 0)");
        });

        expect(await stats({ store: name })).toMatchObject({ behind: 0, pendingDeliveries: 1 });

        const columns = await runInDurableObject(storeStub(name), (instance, state) =>
            state.storage.sql.exec('PRAGMA table_info(deliveries)').toArray().map((column) => column.name));
        expect(columns).toEqual(['aggregate_ulid', 'delivered', 'lease', 'lease_until', 'error', 'failed_at']);
    });
});

// Appends a backlog of TaskAdded events that a stopped call holds, as after a crash. Returns the ULID.
async function backlog(name, count, from = 1) {
    const listUlid = ulid();
    const added = Array.from({ length: count }, (_, index) => storedEvent(from + index, 'TaskAdded', { name: `t${from + index}`, priority: 'low' }, 3));
    await storeStub(name).append('TaskListAggregateRoot', listUlid, from - 1, added, { token: 'stopped' });
    await expireLeases(name);
    return listUlid;
}

describe('Review fixes', () => {
    it('stop a catch-up at its next report when a rebuild pauses the consumer', async () => {
        const name = newStore();
        down.add('Search');
        const listUlid = await backlog(name, 150);
        await redeliver({ store: name }).catch(() => {});
        expect(await behindRows(name)).toMatchObject([{ consumer: 'Search', position: 0 }]);

        // Another request runs the catch-up of Search and has page 1. Then a rebuild of Search starts.
        expect(await storeStub(name).claimBehind(listUlid, 'Search', 'other', true)).toMatchObject({ claimed: true });
        configure({ events, consumers: [Projection, Search] });
        await rebuild({ store: name, consumer: Search, start: true });

        // The report of page 1 gets no page 2, and the lease is free.
        expect(await storeStub(name).ackBehind(listUlid, 'Search', 'other', 100)).toEqual({ owned: true, rows: [] });
        expect(await behindRows(name)).toMatchObject([{ consumer: 'Search', position: 100, lease: null }]);
    });

    it('give each consumer its own catch-ups in a sweep, also when one consumer has many old rows', async () => {
        const name = newStore();
        const Index = consumer('Index');
        configure({ events, consumers: [Projection, Search, Index] });

        down.add('Search');
        for (let index = 0; index < 3; index++) {
            await users(name).start().create(`${index}@example.com`, 'hash').save().catch(() => {});
        }

        down.delete('Search');
        down.add('Index');
        const last = users(name).start();
        await last.create('last@example.com', 'hash').save().catch(() => {});
        down.add('Search');
        down.delete('Index');
        await expireRetries(name);

        // Search fails again, and its other rows wait. The catch-up of Index still runs.
        const result = await redeliver({ store: name, limit: 2 });
        expect(result.errors.map((item) => item.consumer)).toEqual(['Search']);
        expect(of('Index')).toContain('Index UserCreated@1');
        expect((await behindRows(name)).filter((row) => row.consumer === 'Index')).toEqual([]);
    });

    it('make redeliver() return the stopped deliveries when the event store has no dueBehind(), as in version 0.3', async () => {
        const name = newStore();
        await backlog(name, 1);

        env.OLD_STORE = {
            getByName(store) {
                const stub = storeStub(store);

                return new Proxy({}, {
                    get(target, method) {
                        if (method === 'then') {
                            return undefined;
                        }

                        if (method === 'dueBehind') {
                            return async () => {
                                throw new TypeError('The RPC receiver does not implement "dueBehind".');
                            };
                        }

                        return (...args) => stub[method](...args);
                    },
                });
            },
        };

        expect(await redeliver({ store: name, binding: 'OLD_STORE' })).toEqual({ aggregates: 1, events: 1, errors: [] });
    });

    it('start the due catch-ups after a save() whose delivery has a consumer error', async () => {
        const name = newStore();
        const Index = consumer('Index');
        configure({ events, consumers: [Projection, Search, Index] });

        down.add('Search');
        const user = users(name).start();
        await user.create('otar@example.com', 'hash').save().catch(() => {});
        down.delete('Search');
        await expireRetries(name);

        down.add('Index');
        await expect(user.markActive().save()).rejects.toBeInstanceOf(ConsumerError);

        await vi.waitFor(() => expect(of('Search')).toEqual(['Search UserCreated@1', 'Search UserMarkedActive@2']));
    });

    it('make redeliver() of the wrong class change nothing', async () => {
        const name = newStore();
        down.add('Search');
        const user = users(name).start();
        await user.create('otar@example.com', 'hash').save().catch(() => {});
        const before = await behindRows(name);

        await expect(TaskListAggregateRoot.store(name).redeliver(user.ulid)).rejects.toMatchObject({ code: 'AGGREGATE_TYPE_MISMATCH' });
        expect(await behindRows(name)).toEqual(before);
    });

    it('delete the row of a forgotten aggregate whose catch-up stopped before its last report', async () => {
        const name = newStore();
        down.add('Search');
        const user = users(name).start();
        await user.create('otar@example.com', 'hash').save().catch(() => {});

        // A catch-up holds the lease and stops. forget() keeps the row of an active lease.
        await storeStub(name).claimBehind(user.ulid, 'Search', 'stopped', true);
        await storeStub(name).forget(user.ulid);
        expect(await behindRows(name)).toHaveLength(1);

        await runInDurableObject(storeStub(name), (instance, state) => {
            state.storage.sql.exec('UPDATE behind SET lease_until = 0');
        });

        await redeliver({ store: name });
        expect(await behindRows(name)).toEqual([]);
    });

    it('move the cursor of a stopped delivery to just before the first failed event', async () => {
        const name = newStore();
        const ProjectionAt2 = consumer('ProjectionAt2', new Set([2]));
        const SearchAt3 = consumer('SearchAt3', new Set([3]));
        configure({ events, consumers: [ProjectionAt2, SearchAt3] });

        const listUlid = await backlog(name, 3);
        const { errors } = await redeliver({ store: name });

        // Both consumers failed: the delivery stops at version 2, the first failed event.
        expect(errors[0].error.undelivered.map((meta) => meta.version)).toEqual([2, 3]);
        expect(await deliveryRows(name)).toMatchObject([{ aggregate_ulid: listUlid, delivered: 1 }]);
        expect((await listBehind({ store: name })).rows).toMatchObject([{ consumer: null, failedVersion: 2, type: 'TaskAdded' }]);
    });

    it('stop a delivery just before an event that cannot load, and let skip() skip exactly that event', async () => {
        const name = newStore();
        const listUlid = await backlog(name, 1);
        await storeStub(name).append('TaskListAggregateRoot', listUlid, 1, [storedEvent(2, 'NoSuchEvent', {})]);
        await storeStub(name).append('TaskListAggregateRoot', listUlid, 2, [storedEvent(3, 'TaskAdded', { name: 't3', priority: 'low' }, 3)]);
        await expireLeases(name);

        const { errors } = await redeliver({ store: name });
        expect(errors[0].error.code).toBe('UNKNOWN_EVENT');
        expect(of('Projection')).toEqual(['Projection TaskAdded@1']);

        const [row] = (await listBehind({ store: name })).rows;
        expect(row).toMatchObject({ consumer: null, failedVersion: 2, type: 'NoSuchEvent' });

        expect(await skip({ store: name, aggregateUlid: listUlid, version: 2 })).toEqual({ skipped: true, position: 2 });
        expect(await TaskListAggregateRoot.store(name).redeliver(listUlid)).toBe(1);
        expect(of('Projection')).toEqual(['Projection TaskAdded@1', 'Projection TaskAdded@3']);
    });

    it('keep the failures of earlier pages in the error of a stop', async () => {
        const name = newStore();
        const EarlyFail = consumer('EarlyFail', new Set([10]));
        const LateFail = consumer('LateFail', new Set([120]));
        configure({ events, consumers: [EarlyFail, LateFail] });

        await backlog(name, 150);
        const { errors } = await redeliver({ store: name });

        expect(errors[0].error.consumer).toBe('LateFail');
        expect(errors[0].error.failures.map((failure) => failure.consumer)).toEqual(['EarlyFail', 'LateFail']);
    });
});
