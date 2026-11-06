import { DurableObject } from 'cloudflare:workers';

const EVENTS_TABLE = `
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
        metadata       TEXT,
        UNIQUE (aggregate_ulid, version)
    )
`;

// One row for each aggregate that has events that not all consumers got, or a delivery that runs.
// Without a row, all events of the aggregate are delivered. WITHOUT ROWID: a row write is one write, without a second index.
// error and failed_at describe the last failure of a stopped delivery.
const DELIVERIES_TABLE = `
    CREATE TABLE IF NOT EXISTS deliveries (
        aggregate_ulid TEXT    PRIMARY KEY,
        delivered      INTEGER NOT NULL,
        lease          TEXT,
        lease_until    INTEGER NOT NULL DEFAULT 0,
        error          TEXT,
        failed_at      TEXT
    ) WITHOUT ROWID
`;

// The aggregates that forget() erased.
const FORGOTTEN_TABLE = `
    CREATE TABLE IF NOT EXISTS forgotten (
        aggregate_ulid TEXT PRIMARY KEY,
        forgotten_at   TEXT NOT NULL
    ) WITHOUT ROWID
`;

const COLUMNS = 'event_ulid, aggregate_type, version, type, schema_version, payload, created_at, metadata';

// One RPC result can have a maximum of 32 MiB. A page stays far below it.
const PAGE_BYTES = 16 * 1024 * 1024;

// A deliverer must report its progress in this time. If it does not, another call can take the delivery.
const LEASE_MS = 60_000;

// The maximum number of events in one page of a delivery. handleAll() gets one page in one call.
const DELIVERY_PAGE = 100;

// A stored error message has at most this number of characters.
const MAX_ERROR_LENGTH = 500;

/**
 * The Durable Object that keeps the events. Export it from your Worker entry.
 *
 * All methods are safe to call again with the same arguments, for example after a reset of the Durable Object.
 */
export class EventStore extends DurableObject {
    #ready = false;

    /**
     * Returns one page of the events of an aggregate after a version, up to an optional last version.
     * If complete is false, ask for the next page.
     */
    load(aggregateUlid, afterVersion = 0, untilVersion = Number.MAX_SAFE_INTEGER) {
        // A load() of an unknown aggregate must not store anything, thus only a write makes the tables.
        if (!this.#tables(false)) {
            return { rows: [], complete: true };
        }

        if (this.#isForgotten(aggregateUlid)) {
            return { rows: [], complete: true, forgotten: true };
        }

        return page(this.ctx.storage.sql.exec(
            `SELECT ${COLUMNS} FROM events WHERE aggregate_ulid = ? AND version > ? AND version <= ? ORDER BY version`,
            aggregateUlid,
            afterVersion,
            untilVersion,
        ));
    }

    /**
     * Stores the events of an aggregate, if the aggregate has the expected version.
     * With options.token, it also gives the delivery lease of the aggregate, if the lease is free.
     */
    append(aggregateType, aggregateUlid, expectedVersion, events, options = undefined) {
        checkBatch(expectedVersion, events);
        this.#tables(true);

        // Without consumers, save() sends no token. Then the event store records no delivery.
        const token = options?.token;
        const sql = this.ctx.storage.sql;

        return this.ctx.storage.transactionSync(() => {
            const last = lastVersion(sql, aggregateUlid);

            if (this.#isForgotten(aggregateUlid)) {
                return { stored: false, forgotten: true, lastVersion: last, storedCount: 0 };
            }

            // The number of stored events after the expected version.
            const stored = last - expectedVersion;
            let first = 0;

            if (stored !== 0) {
                // A retry after a lost response: the first part of the batch, or all of it, can be stored already.
                // Compare each stored event after the expected version with the event at the same place in the batch.
                const count = Math.min(Math.max(stored, 0), events.length);
                const rows = sql.exec(
                    'SELECT event_ulid FROM events WHERE aggregate_ulid = ? AND version > ? AND version <= ? ORDER BY version',
                    aggregateUlid,
                    expectedVersion,
                    expectedVersion + count,
                ).toArray();

                let matched = 0;

                while (matched < rows.length && rows[matched].event_ulid === events[matched].eventUlid) {
                    matched++;
                }

                if (stored < 0 || matched < count) {
                    if (token !== undefined) {
                        this.#release(aggregateUlid, token, last);
                    }

                    // A version conflict is a normal result, not an error. storedCount events of the batch are stored.
                    return { stored: false, lastVersion: last, storedCount: matched };
                }

                first = count;
            }

            for (const event of events.slice(first)) {
                sql.exec(
                    'INSERT INTO events (event_ulid, aggregate_type, aggregate_ulid, version, type, schema_version, payload, created_at, metadata) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)',
                    event.eventUlid,
                    aggregateType,
                    aggregateUlid,
                    event.version,
                    event.type,
                    event.schemaVersion,
                    event.payload,
                    event.createdAt,
                    event.metadata,
                );
            }

            const result = { stored: true, lastVersion: expectedVersion + events.length };

            if (token !== undefined) {
                result.delivery = this.#lease(aggregateUlid, token, expectedVersion);
            }

            return result;
        });
    }

    /**
     * Records that the holder of the lease delivered the events up to a version.
     * Returns the next page of events to deliver. No rows: the delivery is complete, and the lease is free.
     * With release, the lease is free at once, for example after a consumer error.
     * report.error: the error of a stopped delivery.
     */
    ack(aggregateUlid, token, deliveredVersion, release = false, report = undefined) {
        checkReport(report);

        if (!this.#tables(false)) {
            return { owned: false, rows: [] };
        }

        const sql = this.ctx.storage.sql;

        return this.ctx.storage.transactionSync(() => {
            const row = this.#delivery(aggregateUlid);

            // Another call took the lease, or forget() erased the aggregate.
            if (!row || row.lease !== token) {
                return { owned: false, rows: [] };
            }

            // forget() keeps the row of an active delivery, so that it can wait for the end of the delivery.
            if (this.#isForgotten(aggregateUlid)) {
                sql.exec('DELETE FROM deliveries WHERE aggregate_ulid = ?', aggregateUlid);
                return { owned: false, rows: [] };
            }

            const delivered = Math.max(row.delivered, deliveredVersion);
            const last = lastVersion(sql, aggregateUlid);

            if (delivered >= last) {
                sql.exec('DELETE FROM deliveries WHERE aggregate_ulid = ?', aggregateUlid);
                return { owned: true, rows: [] };
            }

            if (release) {
                const failedAt = report?.error ? new Date().toISOString() : null;

                sql.exec(
                    'UPDATE deliveries SET delivered = ?, lease = NULL, lease_until = ?, error = ?, failed_at = ? WHERE aggregate_ulid = ?',
                    delivered,
                    Date.now(),
                    report?.error ? errorText(report.error) : null,
                    failedAt,
                    aggregateUlid,
                );

                return { owned: true, rows: [] };
            }

            sql.exec('UPDATE deliveries SET delivered = ?, lease_until = ? WHERE aggregate_ulid = ?', delivered, Date.now() + LEASE_MS, aggregateUlid);

            return { owned: true, rows: this.#rowsAfter(aggregateUlid, delivered) };
        });
    }

    /**
     * Takes the delivery lease of an aggregate for redeliver(), if the aggregate has events to deliver
     * and the lease is free. Returns the first page of these events.
     * With aggregateTypes, the stored aggregate type must be one of these names. Else the result has
     * mismatch, and nothing changes.
     */
    claim(aggregateUlid, token, aggregateTypes = undefined) {
        if (!this.#tables(false)) {
            return { claimed: false, rows: [] };
        }

        return this.ctx.storage.transactionSync(() => {
            const mismatch = this.#mismatch(aggregateUlid, aggregateTypes);

            if (mismatch) {
                return { claimed: false, mismatch, rows: [] };
            }

            const row = this.#delivery(aggregateUlid);

            if (!row) {
                return { claimed: false, rows: [] };
            }

            const now = Date.now();

            if (this.#isForgotten(aggregateUlid)) {
                if (row.lease === null || row.lease_until <= now) {
                    this.ctx.storage.sql.exec('DELETE FROM deliveries WHERE aggregate_ulid = ?', aggregateUlid);
                }

                return { claimed: false, rows: [] };
            }

            if (row.lease !== null && row.lease_until > now && row.lease !== token) {
                return { claimed: false, busy: true, rows: [] };
            }

            this.ctx.storage.sql.exec('UPDATE deliveries SET lease = ?, lease_until = ? WHERE aggregate_ulid = ?', token, now + LEASE_MS, aggregateUlid);

            return { claimed: true, delivered: row.delivered, rows: this.#rowsAfter(aggregateUlid, row.delivered) };
        });
    }

    /**
     * Returns one page of the stopped deliveries, in the order of the aggregate ULID, without payloads.
     * For an operator: each row has the failed event and the last error.
     */
    listBehind(limit = 50, after = null) {
        checkLimit(limit);

        if (after !== null && typeof after !== 'string') {
            throw new TypeError('durable-events: listBehind() needs "after" as an aggregate ULID or null.');
        }

        if (!this.#tables(false)) {
            return { rows: [], next: null };
        }

        const sql = this.ctx.storage.sql;
        const rows = sql.exec(
            `SELECT d.aggregate_ulid, d.delivered, d.failed_at, d.error
            FROM deliveries d
            WHERE (d.lease IS NULL OR d.lease_until <= ?)
                AND NOT EXISTS (SELECT 1 FROM forgotten f WHERE f.aggregate_ulid = d.aggregate_ulid)
                AND (? IS NULL OR d.aggregate_ulid > ?)
            ORDER BY d.aggregate_ulid
            LIMIT ?`,
            Date.now(),
            after,
            after,
            limit + 1,
        ).toArray();

        const more = rows.length > limit;
        const list = rows.slice(0, limit).map((row) => {
            const failed = sql.exec(
                'SELECT event_ulid, type, sequence, aggregate_type FROM events WHERE aggregate_ulid = ? AND version = ?',
                row.aggregate_ulid,
                row.delivered + 1,
            ).toArray()[0];

            return {
                aggregateUlid: row.aggregate_ulid,
                aggregateType: failed?.aggregate_type ?? null,
                position: row.delivered,
                failedVersion: row.delivered + 1,
                eventUlid: failed?.event_ulid ?? null,
                type: failed?.type ?? null,
                sequence: failed?.sequence ?? null,
                failedAt: row.failed_at,
                error: row.error === null ? null : JSON.parse(row.error),
            };
        });

        return { rows: list, next: more ? list.at(-1).aggregateUlid : null };
    }

    /**
     * Skips one event: the event after the cursor of a stopped delivery. Refuses while a lease is active (busy).
     */
    skip(aggregateUlid, version) {
        if (!Number.isInteger(version) || version < 1) {
            throw new TypeError(`durable-events: skip() needs a version that is an integer of 1 or more, not ${version}.`);
        }

        if (!this.#tables(false)) {
            return { skipped: false, position: null };
        }

        const sql = this.ctx.storage.sql;

        return this.ctx.storage.transactionSync(() => {
            const now = Date.now();
            const row = this.#delivery(aggregateUlid);

            if (!row || this.#isForgotten(aggregateUlid)) {
                return { skipped: false, position: null };
            }

            const position = row.delivered;

            // A retry after a lost response finds the event skipped already.
            if (position >= version) {
                return { skipped: false, position };
            }

            if (version !== position + 1 || version > lastVersion(sql, aggregateUlid)) {
                return { skipped: false, position, next: false };
            }

            if (row.lease !== null && row.lease_until > now) {
                return { skipped: false, position, busy: true };
            }

            if (version >= lastVersion(sql, aggregateUlid)) {
                sql.exec('DELETE FROM deliveries WHERE aggregate_ulid = ?', aggregateUlid);
            } else {
                sql.exec(
                    'UPDATE deliveries SET delivered = ?, lease = NULL, lease_until = ?, error = NULL, failed_at = NULL WHERE aggregate_ulid = ?',
                    version,
                    now,
                    aggregateUlid,
                );
            }

            return { skipped: true, position: version };
        });
    }

    /**
     * Returns the aggregates that have events to deliver and no active delivery. The oldest first.
     */
    undelivered(limit = 100) {
        checkLimit(limit);

        if (!this.#tables(false)) {
            return [];
        }

        return this.ctx.storage.sql.exec(
            `SELECT d.aggregate_ulid AS aggregateUlid,
                (SELECT e.aggregate_type FROM events e WHERE e.aggregate_ulid = d.aggregate_ulid ORDER BY e.version DESC LIMIT 1) AS aggregateType
            FROM deliveries d
            WHERE (d.lease IS NULL OR d.lease_until <= ?)
                AND NOT EXISTS (SELECT 1 FROM forgotten f WHERE f.aggregate_ulid = d.aggregate_ulid)
            ORDER BY d.lease_until, d.aggregate_ulid
            LIMIT ?`,
            Date.now(),
            limit,
        ).toArray();
    }

    /**
     * Returns one page of all events of this instance after a sequence number, in the order of storage.
     * The events of forgotten aggregates are not in the result. If complete is false, ask for the next page.
     */
    readAll(afterSequence = 0, limit = 1000) {
        checkLimit(limit);

        if (!this.#tables(false)) {
            return { rows: [], complete: true };
        }

        return page(this.ctx.storage.sql.exec(
            `SELECT sequence, aggregate_ulid, ${COLUMNS} FROM events e
            WHERE sequence > ? AND NOT EXISTS (SELECT 1 FROM forgotten f WHERE f.aggregate_ulid = e.aggregate_ulid)
            ORDER BY sequence
            LIMIT ?`,
            afterSequence,
            limit + 1,
        ), limit);
    }

    /**
     * Erases the payloads and the metadata of all events of an aggregate. The versions stay, thus the aggregate cannot start again.
     * With aggregateTypes, the stored aggregate type must be one of these names.
     * activeLeases has the token of the delivery that runs now. The delivery stops at its next report.
     */
    forget(aggregateUlid, aggregateTypes = undefined) {
        this.#tables(true);
        const sql = this.ctx.storage.sql;

        return this.ctx.storage.transactionSync(() => {
            const stored = sql.exec('SELECT aggregate_type FROM events WHERE aggregate_ulid = ? ORDER BY version DESC LIMIT 1', aggregateUlid).toArray()[0];

            if (stored && aggregateTypes && !aggregateTypes.includes(stored.aggregate_type)) {
                return { forgotten: false, aggregateType: stored.aggregate_type };
            }

            const { count } = sql.exec('SELECT COUNT(*) AS count FROM events WHERE aggregate_ulid = ?', aggregateUlid).one();
            sql.exec("UPDATE events SET payload = '{}', metadata = NULL WHERE aggregate_ulid = ?", aggregateUlid);
            sql.exec('INSERT OR IGNORE INTO forgotten (aggregate_ulid, forgotten_at) VALUES (?, ?)', aggregateUlid, new Date().toISOString());

            return { forgotten: true, events: count, activeLeases: this.#activeLeases(aggregateUlid) };
        });
    }

    /**
     * Returns the token of the delivery that runs now for a forgotten aggregate.
     * forget() calls it until the delivery ends.
     */
    activeLeases(aggregateUlid) {
        if (!this.#tables(false)) {
            return [];
        }

        return this.ctx.storage.transactionSync(() => this.#activeLeases(aggregateUlid));
    }

    /**
     * Returns the size of the database in bytes, the last sequence number, the number of aggregates with events
     * to deliver, and the number of these deliveries that wait without an active lease. For a warning before
     * the instance is full (SQLITE_FULL), and for an alert about deliveries that do not continue.
     */
    stats() {
        const sql = this.ctx.storage.sql;
        const stats = {
            databaseSize: sql.databaseSize,
            lastSequence: 0,
            pendingDeliveries: 0,
            stoppedDeliveries: 0,
        };

        if (!this.#tables(false)) {
            return stats;
        }

        stats.lastSequence = sql.exec('SELECT COALESCE(MAX(sequence), 0) AS value FROM events').one().value;
        stats.pendingDeliveries = sql.exec('SELECT COUNT(*) AS value FROM deliveries').one().value;

        // The same filter as undelivered(): the deliveries that redeliver() can take now.
        stats.stoppedDeliveries = sql.exec(
            `SELECT COUNT(*) AS value FROM deliveries d
            WHERE (d.lease IS NULL OR d.lease_until <= ?)
                AND NOT EXISTS (SELECT 1 FROM forgotten f WHERE f.aggregate_ulid = d.aggregate_ulid)`,
            Date.now(),
        ).one().value;

        return stats;
    }

    // Gives the lease to the token if the lease is free, expired, or the lease of the token already.
    #lease(aggregateUlid, token, expectedVersion) {
        const sql = this.ctx.storage.sql;
        const row = this.#delivery(aggregateUlid);
        const now = Date.now();

        if (!row) {
            // Without a row, the events before the batch are delivered. The batch itself is not: an earlier try
            // without a token can have stored it, for example a save() before setupDurableEvents() added consumers.
            // If a delivery got the batch already, the consumers get it again: delivery is at least once.
            sql.exec('INSERT INTO deliveries (aggregate_ulid, delivered, lease, lease_until) VALUES (?, ?, ?, ?)', aggregateUlid, expectedVersion, token, now + LEASE_MS);
            return { delivered: expectedVersion };
        }

        if (row.lease === null || row.lease_until <= now || row.lease === token) {
            sql.exec('UPDATE deliveries SET lease = ?, lease_until = ? WHERE aggregate_ulid = ?', token, now + LEASE_MS, aggregateUlid);
            return { delivered: row.delivered };
        }

        // Another call delivers the events of this aggregate now. It also delivers the events of this call.
        return null;
    }

    #release(aggregateUlid, token, last) {
        const row = this.#delivery(aggregateUlid);

        if (!row || row.lease !== token) {
            return;
        }

        if (row.delivered >= last) {
            this.ctx.storage.sql.exec('DELETE FROM deliveries WHERE aggregate_ulid = ?', aggregateUlid);
        } else {
            this.ctx.storage.sql.exec('UPDATE deliveries SET lease = NULL, lease_until = ? WHERE aggregate_ulid = ?', Date.now(), aggregateUlid);
        }
    }

    #delivery(aggregateUlid) {
        return this.ctx.storage.sql.exec('SELECT delivered, lease, lease_until FROM deliveries WHERE aggregate_ulid = ?', aggregateUlid).toArray()[0];
    }

    // A forgotten aggregate has nothing to deliver. Removes its delivery row, but keeps the row of a delivery
    // that runs now, and returns its token: the delivery stops at its next ack().
    #forgetDelivery(aggregateUlid) {
        const row = this.#delivery(aggregateUlid);

        if (row && row.lease !== null && row.lease_until > Date.now()) {
            return row.lease;
        }

        if (row) {
            this.ctx.storage.sql.exec('DELETE FROM deliveries WHERE aggregate_ulid = ?', aggregateUlid);
        }

        return null;
    }

    // The stored aggregate type, if it is not one of the given names. Else null.
    #mismatch(aggregateUlid, aggregateTypes) {
        if (aggregateTypes === undefined || aggregateTypes === null) {
            return null;
        }

        if (!Array.isArray(aggregateTypes) || !aggregateTypes.every((type) => typeof type === 'string')) {
            throw new TypeError('durable-events: aggregateTypes must be an array of aggregate type names.');
        }

        const stored = this.ctx.storage.sql.exec(
            'SELECT aggregate_type FROM events WHERE aggregate_ulid = ? ORDER BY version DESC LIMIT 1',
            aggregateUlid,
        ).toArray()[0];

        return stored && !aggregateTypes.includes(stored.aggregate_type) ? stored.aggregate_type : null;
    }

    // The token of the active lease of a forgotten aggregate, in an array with zero or one item.
    #activeLeases(aggregateUlid) {
        const deliveryLease = this.#forgetDelivery(aggregateUlid);

        return deliveryLease === null ? [] : [deliveryLease];
    }

    // One page of events after a version.
    #rowsAfter(aggregateUlid, afterVersion) {
        return page(this.ctx.storage.sql.exec(
            `SELECT ${COLUMNS} FROM events WHERE aggregate_ulid = ? AND version > ? ORDER BY version LIMIT ?`,
            aggregateUlid,
            afterVersion,
            DELIVERY_PAGE + 1,
        ), DELIVERY_PAGE).rows;
    }

    #isForgotten(aggregateUlid) {
        return this.ctx.storage.sql.exec('SELECT 1 FROM forgotten WHERE aggregate_ulid = ?', aggregateUlid).toArray().length > 0;
    }

    // Makes the three tables in one transaction if create is true. Returns false if there is no events table.
    #tables(create) {
        if (this.#ready) {
            return true;
        }

        const sql = this.ctx.storage.sql;

        if (sql.exec("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'events'").toArray().length === 0) {
            if (!create) {
                return false;
            }

            this.ctx.storage.transactionSync(() => {
                sql.exec(EVENTS_TABLE);
                sql.exec(DELIVERIES_TABLE);
                sql.exec(FORGOTTEN_TABLE);
            });
        }

        this.#ready = true;
        return true;
    }
}

function lastVersion(sql, aggregateUlid) {
    return sql.exec('SELECT COALESCE(MAX(version), 0) AS last FROM events WHERE aggregate_ulid = ?', aggregateUlid).one().last;
}

// Reads rows until the page has the maximum number of bytes or rows.
function page(cursor, limit = Infinity) {
    const rows = [];
    let bytes = 0;

    for (const row of cursor) {
        // RPC can send a string as UTF-16: 2 bytes for each character. 1 KB is for the other columns.
        bytes += 2 * (row.payload.length + (row.metadata?.length ?? 0)) + 1024;

        if (rows.length > 0 && (bytes > PAGE_BYTES || rows.length >= limit)) {
            return { rows, complete: false };
        }

        rows.push(row);
    }

    return { rows, complete: true };
}

// The library never sends a batch that fails these checks. They stop an error in a script that calls append() itself.
function checkBatch(expectedVersion, events) {
    if (!Number.isInteger(expectedVersion) || expectedVersion < 0) {
        throw new TypeError(`durable-events: append() needs an expected version that is an integer of 0 or more, not ${expectedVersion}.`);
    }

    if (!Array.isArray(events) || events.length === 0) {
        throw new TypeError('durable-events: append() needs an array with at least one event.');
    }

    for (const [index, event] of events.entries()) {
        if (event?.version !== expectedVersion + index + 1) {
            throw new TypeError(`durable-events: event ${index} of the batch has version ${event?.version}, not ${expectedVersion + index + 1}.`);
        }

        for (const key of ['eventUlid', 'type', 'payload', 'createdAt']) {
            if (typeof event[key] !== 'string') {
                throw new TypeError(`durable-events: event ${index} of the batch has no ${key} string.`);
            }
        }

        if (event.metadata !== null && typeof event.metadata !== 'string') {
            throw new TypeError(`durable-events: event ${index} of the batch has metadata that is not a string or null.`);
        }

        if (!(Number.isInteger(event.schemaVersion) && event.schemaVersion >= 1)) {
            throw new TypeError(`durable-events: event ${index} of the batch has schema version ${event.schemaVersion}. A schema version is an integer of 1 or more.`);
        }
    }
}

// The report of ack(): the error of a stopped delivery.
function checkReport(report) {
    if (report === undefined || report === null) {
        return;
    }

    if (typeof report !== 'object') {
        throw new TypeError('durable-events: the report of ack() must be an object.');
    }

    if (report.error !== undefined) {
        checkError(report.error);
    }
}

function checkError(error) {
    if (error === null || typeof error !== 'object' || typeof error.name !== 'string' || typeof error.message !== 'string') {
        throw new TypeError('durable-events: an error must be an object with a name and a message.');
    }
}

// The stored form of an error: JSON with the name and a short message, without a stack.
function errorText({ name, message }) {
    return JSON.stringify({ name: name.slice(0, 100), message: message.slice(0, MAX_ERROR_LENGTH) });
}

function checkLimit(limit) {
    if (!Number.isInteger(limit) || limit < 1) {
        throw new TypeError(`durable-events: the limit must be an integer of 1 or more, not ${limit}.`);
    }
}
