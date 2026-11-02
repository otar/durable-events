import { DurableObject } from 'cloudflare:workers';

const SCHEMA = `
    CREATE TABLE IF NOT EXISTS events (
        sequence       INTEGER PRIMARY KEY,
        event_ulid     TEXT    NOT NULL,
        aggregate_type TEXT    NOT NULL,
        aggregate_ulid TEXT    NOT NULL,
        version        INTEGER NOT NULL,
        type           TEXT    NOT NULL,
        payload        TEXT    NOT NULL,
        created_at     TEXT    NOT NULL,
        UNIQUE (aggregate_ulid, version)
    )
`;

/**
 * The Durable Object that keeps the events. Export it from your Worker entry.
 */
export class EventStore extends DurableObject {
    #hasTable = false;

    load(aggregateUlid) {
        // A load() of an unknown aggregate must not store anything, thus only append() makes the table.
        if (!this.#tableExists()) {
            return [];
        }

        return this.ctx.storage.sql
            .exec(
                'SELECT event_ulid, aggregate_type, version, type, payload, created_at FROM events WHERE aggregate_ulid = ? ORDER BY version',
                aggregateUlid,
            )
            .toArray();
    }

    append(aggregateType, aggregateUlid, expectedVersion, events) {
        const sql = this.ctx.storage.sql;

        if (!this.#tableExists()) {
            sql.exec(SCHEMA);
            this.#hasTable = true;
        }

        return this.ctx.storage.transactionSync(() => {
            const { last } = sql
                .exec('SELECT COALESCE(MAX(version), 0) AS last FROM events WHERE aggregate_ulid = ?', aggregateUlid)
                .one();

            if (last !== expectedVersion) {
                // A retry after a lost response: the events are stored already.
                const stored = sql
                    .exec('SELECT event_ulid FROM events WHERE aggregate_ulid = ? AND version = ?', aggregateUlid, expectedVersion + 1)
                    .toArray()[0];

                if (stored?.event_ulid === events[0].eventUlid) {
                    return { stored: true, lastVersion: expectedVersion + events.length };
                }

                // A version conflict is a normal result, not an error.
                return { stored: false, lastVersion: last };
            }

            for (const event of events) {
                sql.exec(
                    'INSERT INTO events (event_ulid, aggregate_type, aggregate_ulid, version, type, payload, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)',
                    event.eventUlid,
                    aggregateType,
                    aggregateUlid,
                    event.version,
                    event.type,
                    event.payload,
                    event.createdAt,
                );
            }

            return { stored: true, lastVersion: last + events.length };
        });
    }

    #tableExists() {
        this.#hasTable ||= this.ctx.storage.sql
            .exec("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'events'")
            .toArray().length > 0;

        return this.#hasTable;
    }
}
