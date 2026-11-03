import { DurableObject } from 'cloudflare:workers';

const SCHEMA = `
    CREATE TABLE IF NOT EXISTS events (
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

// One RPC result can have a maximum of 32 MiB. A page of load() stays far below it.
const PAGE_BYTES = 16 * 1024 * 1024;

/**
 * The Durable Object that keeps the events. Export it from your Worker entry.
 */
export class EventStore extends DurableObject {
    #hasTable = false;

    /**
     * Returns one page of the events after a version. If complete is false, ask for the next page.
     */
    load(aggregateUlid, afterVersion = 0) {
        // A load() of an unknown aggregate must not store anything, thus only append() makes the table.
        if (!this.#tableExists()) {
            return { rows: [], complete: true };
        }

        const cursor = this.ctx.storage.sql.exec(
            'SELECT event_ulid, aggregate_type, version, type, schema_version, payload, created_at FROM events WHERE aggregate_ulid = ? AND version > ? ORDER BY version',
            aggregateUlid,
            afterVersion,
        );

        const rows = [];
        let bytes = 0;

        for (const row of cursor) {
            // RPC can send a string as UTF-16: 2 bytes for each character. 1 KB is for the other columns.
            bytes += 2 * row.payload.length + 1024;

            if (rows.length > 0 && bytes > PAGE_BYTES) {
                return { rows, complete: false };
            }

            rows.push(row);
        }

        return { rows, complete: true };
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

            let newEvents = events;

            if (last !== expectedVersion) {
                // A retry after a lost response: the first part of the batch, or all of it, can be stored already.
                // The batch starts at expectedVersion + 1. If the stored event at the end of that part is the same
                // event, the part is stored, and only the rest of the batch is new.
                const count = Math.min(last - expectedVersion, events.length);
                const stored = count > 0
                    ? sql.exec('SELECT event_ulid FROM events WHERE aggregate_ulid = ? AND version = ?', aggregateUlid, expectedVersion + count).toArray()[0]
                    : undefined;

                if (!stored || stored.event_ulid !== events[count - 1].eventUlid) {
                    // A version conflict is a normal result, not an error.
                    return { stored: false, lastVersion: last };
                }

                newEvents = events.slice(count);
            }

            for (const event of newEvents) {
                sql.exec(
                    'INSERT INTO events (event_ulid, aggregate_type, aggregate_ulid, version, type, schema_version, payload, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
                    event.eventUlid,
                    aggregateType,
                    aggregateUlid,
                    event.version,
                    event.type,
                    // A caller of version 0.1 sends no schema version. It has no upcasters, thus version 1 is correct.
                    event.schemaVersion ?? 1,
                    event.payload,
                    event.createdAt,
                );
            }

            return { stored: true, lastVersion: expectedVersion + events.length };
        });
    }

    #tableExists() {
        if (!this.#hasTable) {
            const sql = this.ctx.storage.sql;
            this.#hasTable = sql.exec("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'events'").toArray().length > 0;

            // A table of version 0.1 has no schema_version column. Its events have schema version 1.
            if (this.#hasTable && !sql.exec('PRAGMA table_info(events)').toArray().some((column) => column.name === 'schema_version')) {
                sql.exec('ALTER TABLE events ADD COLUMN schema_version INTEGER NOT NULL DEFAULT 1');
            }
        }

        return this.#hasTable;
    }
}
