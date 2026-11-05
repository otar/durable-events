import { runInDurableObject } from 'cloudflare:test';
import { env } from 'cloudflare:workers';
import { beforeEach, describe, expect, it } from 'vitest';
import { EventConsumer, configure, ulid } from '../src/index.js';
import UserAggregateRoot from './fixtures/aggregates/UserAggregateRoot.js';
import { deliveryRows, expireLeases, storedEvent } from './helpers.js';

const events = import.meta.glob('./fixtures/events/*.js', { eager: true, import: 'default' });

const newName = () => `store-${ulid()}`;
const stub = (name) => env.EVENT_STORE.getByName(name);

// A user event as append() gets it.
const userEvent = (version) => storedEvent(version, 'UserMarkedActive', {});

// Stores `count` events for a new aggregate, with a lease for the token. Returns the ULID of the aggregate.
async function seed(name, count, token) {
    const aggregateUlid = ulid();
    const batch = Array.from({ length: count }, (_, index) => userEvent(index + 1));
    await stub(name).append('UserAggregateRoot', aggregateUlid, 0, batch, token === undefined ? undefined : { token });

    return aggregateUlid;
}

// An RPC promise that rejects is reported as unhandled, unless an async function awaits it.
const settle = async (call) => await call();

const versions = (rows) => rows.map((row) => row.version);

beforeEach(() => {
    configure({ events });
});

describe('append()', () => {
    const invalid = [
        ['an empty batch', 0, () => []],
        ['a value that is not an array', 0, () => 'events'],
        ['a version gap', 0, () => [userEvent(1), userEvent(3)]],
        ['a first version that is not expectedVersion + 1', 1, () => [userEvent(1)]],
        ['a negative expectedVersion', -1, () => [userEvent(0)]],
        ['an expectedVersion that is not an integer', 1.5, () => [userEvent(2.5)]],
        ['a schemaVersion of 0', 0, () => [{ ...userEvent(1), schemaVersion: 0 }]],
        ['a schemaVersion that is not an integer', 0, () => [{ ...userEvent(1), schemaVersion: 1.5 }]],
        ['no eventUlid', 0, () => [{ ...userEvent(1), eventUlid: undefined }]],
        ['no type', 0, () => [{ ...userEvent(1), type: undefined }]],
        ['no payload', 0, () => [{ ...userEvent(1), payload: undefined }]],
        ['no createdAt', 0, () => [{ ...userEvent(1), createdAt: undefined }]],
        ['a payload that is not a string', 0, () => [{ ...userEvent(1), payload: {} }]],
    ];

    it.each(invalid)('rejects %s with a TypeError, and stores nothing', async (description, expectedVersion, makeBatch) => {
        const name = newName();
        const aggregateUlid = ulid();

        await expect(settle(() => stub(name).append('UserAggregateRoot', aggregateUlid, expectedVersion, makeBatch()))).rejects.toThrow(TypeError);

        expect(await stub(name).load(aggregateUlid)).toEqual({ rows: [], complete: true });
        expect((await stub(name).stats()).lastSequence).toBe(0);
    });

    it('rejects a bad batch after earlier events without changing the stored events', async () => {
        const name = newName();
        const aggregateUlid = await seed(name, 1);

        await expect(settle(() => stub(name).append('UserAggregateRoot', aggregateUlid, 1, [userEvent(2), userEvent(4)]))).rejects.toThrow(TypeError);

        expect(versions((await stub(name).load(aggregateUlid)).rows)).toEqual([1]);
    });
});

describe('append() with a token', () => {
    it('gives the lease to the first token, and to no other token while the lease is active', async () => {
        const name = newName();
        const aggregateUlid = ulid();
        const [first, second] = [ulid(), ulid()];

        const one = await stub(name).append('UserAggregateRoot', aggregateUlid, 0, [userEvent(1)], { token: first });
        expect(one).toMatchObject({ stored: true, delivery: { delivered: 0 } });

        const two = await stub(name).append('UserAggregateRoot', aggregateUlid, 1, [userEvent(2)], { token: second });
        expect(two).toMatchObject({ stored: true, delivery: null });

        // The first token still has the lease, thus it starts at the first undelivered event.
        const three = await stub(name).append('UserAggregateRoot', aggregateUlid, 2, [userEvent(3)], { token: first });
        expect(three).toMatchObject({ stored: true, delivery: { delivered: 0 } });
    });

    it('gives the lease to another token after the lease expired', async () => {
        const name = newName();
        const aggregateUlid = ulid();

        await stub(name).append('UserAggregateRoot', aggregateUlid, 0, [userEvent(1)], { token: ulid() });
        await expireLeases(name);

        const result = await stub(name).append('UserAggregateRoot', aggregateUlid, 1, [userEvent(2)], { token: ulid() });
        expect(result).toMatchObject({ stored: true, delivery: { delivered: 0 } });
    });

    it('gives no delivery and no row without a token', async () => {
        const name = newName();
        const aggregateUlid = ulid();

        const result = await stub(name).append('UserAggregateRoot', aggregateUlid, 0, [userEvent(1)]);

        expect(result.stored).toBe(true);
        expect(result.delivery).toBeUndefined();
        expect(await deliveryRows(name)).toEqual([]);
    });
});

describe('ack()', () => {
    it('does not accept a wrong token', async () => {
        const name = newName();
        const aggregateUlid = await seed(name, 2, ulid());

        expect(await stub(name).ack(aggregateUlid, ulid(), 2)).toMatchObject({ owned: false, rows: [] });
        expect(await stub(name).ack(ulid(), ulid(), 1)).toMatchObject({ owned: false, rows: [] });

        // The delivery did not change.
        expect(await deliveryRows(name)).toMatchObject([{ aggregate_ulid: aggregateUlid, delivered: 0 }]);
    });

    it('deletes the delivery row for the last version', async () => {
        const name = newName();
        const token = ulid();
        const aggregateUlid = await seed(name, 2, token);

        expect(await deliveryRows(name)).toHaveLength(1);
        expect(await stub(name).ack(aggregateUlid, token, 2)).toEqual({ owned: true, rows: [], behind: [], due: [] });
        expect(await deliveryRows(name)).toEqual([]);
    });

    it('returns the next rows for an earlier version, and keeps the lease', async () => {
        const name = newName();
        const token = ulid();
        const aggregateUlid = await seed(name, 3, token);

        const result = await stub(name).ack(aggregateUlid, token, 1);

        expect(result.owned).toBe(true);
        expect(versions(result.rows)).toEqual([2, 3]);
        expect(await deliveryRows(name)).toMatchObject([{ delivered: 1, lease: token }]);

        // Another token cannot take the lease.
        expect(await stub(name).claim(aggregateUlid, ulid())).toMatchObject({ claimed: false, busy: true });
    });

    it('frees the lease with release, so that another token can claim', async () => {
        const name = newName();
        const token = ulid();
        const aggregateUlid = await seed(name, 3, token);

        expect(await stub(name).ack(aggregateUlid, token, 1, true)).toEqual({ owned: true, rows: [], behind: [], due: [] });
        expect(await deliveryRows(name)).toMatchObject([{ delivered: 1, lease: null }]);

        const other = ulid();
        const claim = await stub(name).claim(aggregateUlid, other);
        expect(claim).toMatchObject({ claimed: true, delivered: 1 });
        expect(versions(claim.rows)).toEqual([2, 3]);
        expect(await deliveryRows(name)).toMatchObject([{ lease: other }]);
    });

    it('does not move the cursor back', async () => {
        const name = newName();
        const token = ulid();
        const aggregateUlid = await seed(name, 3, token);

        await stub(name).ack(aggregateUlid, token, 2);
        const result = await stub(name).ack(aggregateUlid, token, 1);

        expect(versions(result.rows)).toEqual([3]);
        expect(await deliveryRows(name)).toMatchObject([{ delivered: 2 }]);
    });

    it('returns no rows for an unknown instance, and makes no tables', async () => {
        expect(await stub(newName()).ack(ulid(), ulid(), 1)).toEqual({ owned: false, rows: [], behind: [], due: [] });
    });
});

describe('claim()', () => {
    it('does not claim an aggregate without a delivery row', async () => {
        const name = newName();
        const noRow = await seed(name, 1);
        const delivered = await seed(name, 1, 'done');
        await stub(name).ack(delivered, 'done', 1);

        expect(await stub(name).claim(noRow, ulid())).toEqual({ claimed: false, rows: [], behind: [], due: [] });
        expect(await stub(name).claim(delivered, ulid())).toEqual({ claimed: false, rows: [], behind: [], due: [] });
        expect(await stub(newName()).claim(ulid(), ulid())).toEqual({ claimed: false, rows: [], behind: [], due: [] });
    });

    it('does not claim an aggregate with an active lease of another token', async () => {
        const name = newName();
        const aggregateUlid = await seed(name, 2, ulid());

        expect(await stub(name).claim(aggregateUlid, ulid())).toEqual({ claimed: false, busy: true, rows: [], behind: [], due: [] });
    });

    it('claims a free lease and gives the rows after the cursor', async () => {
        const name = newName();
        const token = ulid();
        const aggregateUlid = await seed(name, 3, token);
        await stub(name).ack(aggregateUlid, token, 2, true);

        const claim = await stub(name).claim(aggregateUlid, ulid());

        expect(claim).toMatchObject({ claimed: true, delivered: 2 });
        expect(versions(claim.rows)).toEqual([3]);
    });

    it('claims an expired lease', async () => {
        const name = newName();
        const aggregateUlid = await seed(name, 2, ulid());
        await expireLeases(name);

        const claim = await stub(name).claim(aggregateUlid, ulid());

        expect(claim).toMatchObject({ claimed: true, delivered: 0 });
        expect(versions(claim.rows)).toEqual([1, 2]);
    });
});

describe('undelivered()', () => {
    it('lists the aggregates with a free or an expired lease, not those with an active lease', async () => {
        const name = newName();

        const expired = await seed(name, 2, ulid());
        await expireLeases(name);

        const active = await seed(name, 2, ulid());

        const freeToken = ulid();
        const free = await seed(name, 2, freeToken);
        await stub(name).ack(free, freeToken, 1, true);

        const list = await stub(name).undelivered(100);

        expect(list.map((item) => item.aggregateUlid).sort()).toEqual([expired, free].sort());
        expect(list.map((item) => item.aggregateUlid)).not.toContain(active);
        expect(list.every((item) => item.aggregateType === 'UserAggregateRoot')).toBe(true);
    });

    it('applies the limit', async () => {
        const name = newName();
        await seed(name, 1, ulid());
        await expireLeases(name);
        await seed(name, 1, ulid());
        await expireLeases(name);

        // Both leases are expired. The default limit of 100 gives both.
        expect(await stub(name).undelivered()).toHaveLength(2);

        const limited = await stub(name).undelivered(1);
        expect(limited).toHaveLength(1);
    });

    it('returns an empty list for an unknown instance', async () => {
        expect(await stub(newName()).undelivered(10)).toEqual([]);
    });

    it('rejects a limit that is not an integer of 1 or more with a TypeError', async () => {
        const name = newName();

        await expect(settle(() => stub(name).undelivered(0))).rejects.toThrow(TypeError);
        await expect(settle(() => stub(name).undelivered(-1))).rejects.toThrow(TypeError);
        await expect(settle(() => stub(name).undelivered(1.5))).rejects.toThrow(TypeError);
    });
});

describe('readAll()', () => {
    it('returns the events of all aggregates in the order of storage', async () => {
        const name = newName();
        const [x, y] = [ulid(), ulid()];

        await stub(name).append('UserAggregateRoot', x, 0, [userEvent(1)]);
        await stub(name).append('UserAggregateRoot', y, 0, [userEvent(1)]);
        await stub(name).append('UserAggregateRoot', x, 1, [userEvent(2)]);

        const result = await stub(name).readAll(0, 100);

        expect(result.complete).toBe(true);
        expect(result.rows.map((row) => [row.aggregate_ulid, row.version])).toEqual([[x, 1], [y, 1], [x, 2]]);
        expect(result.rows.every((row) => Number.isInteger(row.sequence))).toBe(true);
        expect(result.rows.map((row) => row.sequence)).toEqual([...result.rows.map((row) => row.sequence)].sort((a, b) => a - b));
        expect(new Set(result.rows.map((row) => row.sequence)).size).toBe(3);
    });

    it('stops at the limit, and continues after a sequence number', async () => {
        const name = newName();
        await seed(name, 3);

        const first = await stub(name).readAll(0, 2);
        expect(first.complete).toBe(false);
        expect(versions(first.rows)).toEqual([1, 2]);

        const second = await stub(name).readAll(first.rows.at(-1).sequence, 2);
        expect(second.complete).toBe(true);
        expect(versions(second.rows)).toEqual([3]);

        // A limit that equals the number of rows is complete.
        expect((await stub(name).readAll(0, 3)).complete).toBe(true);
        expect(await stub(name).readAll(second.rows[0].sequence, 2)).toEqual({ rows: [], complete: true, scannedTo: second.rows[0].sequence, rebuilding: [] });
    });

    it('does not return the events of forgotten aggregates', async () => {
        const name = newName();
        const gone = await seed(name, 2);
        const kept = await seed(name, 1);

        await stub(name).forget(gone);

        const result = await stub(name).readAll(0, 100);
        expect(result.rows.map((row) => row.aggregate_ulid)).toEqual([kept]);
    });

    it('rejects a limit that is not valid, and returns an empty page for an unknown instance', async () => {
        await expect(settle(() => stub(newName()).readAll(0, 0))).rejects.toThrow(TypeError);
        expect(await stub(newName()).readAll(0, 10)).toEqual({ rows: [], complete: true, scannedTo: 0, rebuilding: [] });
    });
});

describe('stats()', () => {
    it('reports an unknown instance without making tables', async () => {
        const name = newName();
        const stats = await stub(name).stats();

        expect(stats.databaseSize).toBeTypeOf('number');
        expect(stats).toMatchObject({ lastSequence: 0, pendingDeliveries: 0 });

        const tables = await runInDurableObject(stub(name), (instance, state) =>
            state.storage.sql.exec("SELECT name FROM sqlite_master WHERE type = 'table'").toArray().map((row) => row.name));

        expect(tables).not.toContain('events');
        expect(tables).not.toContain('deliveries');
        expect(tables).not.toContain('forgotten');
    });

    it('counts the last sequence and the pending deliveries', async () => {
        const name = newName();
        const token = ulid();
        const aggregateUlid = await seed(name, 2, token);

        const stats = await stub(name).stats();
        expect(stats.lastSequence).toBeGreaterThan(0);
        expect(stats.pendingDeliveries).toBe(1);

        await stub(name).ack(aggregateUlid, token, 2);
        expect((await stub(name).stats()).pendingDeliveries).toBe(0);
    });
});

describe('a table of version 0.2', () => {
    const OLD_EVENTS_TABLE = `
        CREATE TABLE events (
            sequence       INTEGER PRIMARY KEY,
            event_ulid     TEXT    NOT NULL,
            aggregate_type TEXT    NOT NULL,
            aggregate_ulid TEXT    NOT NULL,
            version        INTEGER NOT NULL,
            type           TEXT    NOT NULL,
            schema_version INTEGER NOT NULL DEFAULT 1,
            payload        TEXT    NOT NULL,
            created_at     TEXT    NOT NULL,
            UNIQUE (aggregate_ulid, version)
        )
    `;

    async function oldInstance() {
        const name = newName();
        const userUlid = ulid();

        await runInDurableObject(stub(name), (instance, state) => {
            state.storage.sql.exec(OLD_EVENTS_TABLE);
            state.storage.sql.exec(
                'INSERT INTO events (event_ulid, aggregate_type, aggregate_ulid, version, type, schema_version, payload, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
                ulid(),
                'UserAggregateRoot',
                userUlid,
                1,
                'UserCreated',
                1,
                JSON.stringify({ email: 'otar@example.com', passwordHash: 'hash' }),
                new Date().toISOString(),
            );
        });

        return { name, userUlid };
    }

    it('loads, and makes the new tables', async () => {
        const { name, userUlid } = await oldInstance();

        const user = await UserAggregateRoot.store(name).load(userUlid);
        expect(user.email).toBe('otar@example.com');
        expect(user.version).toBe(1);

        const stats = await stub(name).stats();
        expect(stats).toMatchObject({ lastSequence: 1, pendingDeliveries: 0 });
    });

    it('counts the old events as delivered, thus a consumer gets only the new event', async () => {
        const { name, userUlid } = await oldInstance();
        const seen = [];

        class Projection extends EventConsumer {
            handle(event) {
                seen.push(`${event.meta.type}@${event.meta.version}`);
            }
        }

        configure({ events, consumers: [Projection] });

        const users = UserAggregateRoot.store(name);
        const user = await users.load(userUlid);
        await user.markActive().save();

        expect(seen).toEqual(['UserMarkedActive@2']);
        expect(await deliveryRows(name)).toEqual([]);
        expect(await users.redeliver(userUlid)).toBe(0);
        expect(seen).toEqual(['UserMarkedActive@2']);
    });
});
