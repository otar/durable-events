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

// One row for each consumer that is behind the delivery cursor of an aggregate, after a failure of that consumer.
// The consumer has the events up to position. The normal delivery leaves it out, and a catch-up gives it
// the missing events in version order. Without a row, the consumer follows the delivery cursor.
const BEHIND_TABLE = `
    CREATE TABLE IF NOT EXISTS behind (
        aggregate_ulid TEXT    NOT NULL,
        consumer       TEXT    NOT NULL,
        position       INTEGER NOT NULL,
        attempts       INTEGER NOT NULL,
        retry_at       INTEGER NOT NULL,
        since          TEXT    NOT NULL,
        failed_at      TEXT    NOT NULL,
        error          TEXT,
        lease          TEXT,
        lease_until    INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (aggregate_ulid, consumer)
    ) WITHOUT ROWID
`;

// The aggregates that forget() erased.
const FORGOTTEN_TABLE = `
    CREATE TABLE IF NOT EXISTS forgotten (
        aggregate_ulid TEXT PRIMARY KEY,
        forgotten_at   TEXT NOT NULL
    ) WITHOUT ROWID
`;

// One row for each consumer that a rebuild pauses. The live deliveries leave the consumer out, and the rebuild
// gives it all events in the order of storage. phase: 'pausing' (wait for the deliveries that got a page
// before the pause), then 'running'. position: the consumer has the events up to this sequence number.
// pending_forget: the aggregates that forget() erased during a page, as JSON. rebuild() calls forget() of the
// consumer again for them, and the rebuild does not end while the list is not empty.
const REBUILDS_TABLE = `
    CREATE TABLE IF NOT EXISTS rebuilds (
        consumer        TEXT    PRIMARY KEY,
        phase           TEXT    NOT NULL,
        started_at      INTEGER NOT NULL,
        position        INTEGER NOT NULL,
        reset           INTEGER NOT NULL,
        lease           TEXT,
        lease_until     INTEGER NOT NULL DEFAULT 0,
        failed_sequence INTEGER,
        error           TEXT,
        pending_forget  TEXT
    ) WITHOUT ROWID
`;

const COLUMNS = 'event_ulid, aggregate_type, version, type, schema_version, payload, created_at';

// One RPC result can have a maximum of 32 MiB. A page stays far below it.
const PAGE_BYTES = 16 * 1024 * 1024;

// A deliverer must report its progress in this time. If it does not, another call can take the delivery.
const LEASE_MS = 60_000;

// The maximum number of events in one page of a delivery. handleAll() gets one page in one call.
const DELIVERY_PAGE = 100;

// A filter on types or on time has no index. Thus one readAll() call examines at most this number of
// sequences, also when few rows match.
const SCAN_WINDOW = 10_000;

// The wait before the next catch-up of a consumer after a failure: 1 minute, doubled each time, up to 1 hour.
const RETRY_MS = 60_000;
const MAX_RETRY_MS = 3_600_000;

// A stored error message has at most this number of characters.
const MAX_ERROR_LENGTH = 500;

// A rebuild waits this time after the pause starts. Then each delivery that got a page before the pause has
// ended or lost its lease.
const PAUSE_MS = LEASE_MS + 5_000;

// The maximum number of events in one page of a rebuild.
const REBUILD_PAGE = 1000;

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

        // A caller of version 0.2 sends no token. It delivers its events itself.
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

            const result = { stored: true, lastVersion: expectedVersion + events.length };

            if (token !== undefined) {
                result.delivery = this.#lease(aggregateUlid, token, expectedVersion);
                Object.assign(result, this.#behindOf(aggregateUlid));
            }

            return result;
        });
    }

    /**
     * Records that the holder of the lease delivered the events up to a version.
     * Returns the next page of events to deliver. No rows: the delivery is complete, and the lease is free.
     * With release, the lease is free at once, for example after a consumer error.
     *
     * report.behind: the consumers that failed in this batch, each with its position: the version before its
     * failed event. Each one gets a row in the table behind. report.error: the error of a stopped delivery.
     * The result has behind (the consumers that the delivery leaves out) and due (the consumers whose catch-up can start).
     */
    ack(aggregateUlid, token, deliveredVersion, release = false, report = undefined) {
        checkReport(report);

        if (!this.#tables(false)) {
            return { owned: false, rows: [], behind: [], due: [] };
        }

        const sql = this.ctx.storage.sql;

        return this.ctx.storage.transactionSync(() => {
            const row = this.#delivery(aggregateUlid);

            // Another call took the lease, or forget() erased the aggregate.
            if (!row || row.lease !== token) {
                return { owned: false, rows: [], ...this.#behindOf(aggregateUlid) };
            }

            // forget() keeps the row of an active delivery, so that it can wait for the end of the delivery.
            if (this.#isForgotten(aggregateUlid)) {
                sql.exec('DELETE FROM deliveries WHERE aggregate_ulid = ?', aggregateUlid);
                return { owned: false, rows: [], behind: [], due: [] };
            }

            // Only when the cursor moves: a retry of the same call does not write the rows again.
            if (report?.behind && deliveredVersion > row.delivered) {
                this.#addBehind(aggregateUlid, report.behind, row.delivered, deliveredVersion);
            }

            const delivered = Math.max(row.delivered, deliveredVersion);
            const last = lastVersion(sql, aggregateUlid);

            if (delivered >= last) {
                sql.exec('DELETE FROM deliveries WHERE aggregate_ulid = ?', aggregateUlid);
                return { owned: true, rows: [], ...this.#behindOf(aggregateUlid) };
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

                return { owned: true, rows: [], ...this.#behindOf(aggregateUlid) };
            }

            sql.exec('UPDATE deliveries SET delivered = ?, lease_until = ? WHERE aggregate_ulid = ?', delivered, Date.now() + LEASE_MS, aggregateUlid);

            return { owned: true, rows: this.#rowsAfter(aggregateUlid, delivered), ...this.#behindOf(aggregateUlid) };
        });
    }

    /**
     * Takes the delivery lease of an aggregate for redeliver(), if the aggregate has events to deliver
     * and the lease is free. Returns the first page of these events. The result also has behind and due.
     * With aggregateTypes, the stored aggregate type must be one of these names. Else the result has
     * mismatch, and nothing changes.
     */
    claim(aggregateUlid, token, aggregateTypes = undefined) {
        if (!this.#tables(false)) {
            return { claimed: false, rows: [], behind: [], due: [] };
        }

        return this.ctx.storage.transactionSync(() => {
            const mismatch = this.#mismatch(aggregateUlid, aggregateTypes);

            if (mismatch) {
                return { claimed: false, mismatch, rows: [], behind: [], due: [] };
            }

            const row = this.#delivery(aggregateUlid);

            if (!row) {
                return { claimed: false, rows: [], ...this.#behindOf(aggregateUlid) };
            }

            const now = Date.now();

            if (this.#isForgotten(aggregateUlid)) {
                if (row.lease === null || row.lease_until <= now) {
                    this.ctx.storage.sql.exec('DELETE FROM deliveries WHERE aggregate_ulid = ?', aggregateUlid);
                }

                return { claimed: false, rows: [], behind: [], due: [] };
            }

            if (row.lease !== null && row.lease_until > now && row.lease !== token) {
                return { claimed: false, busy: true, rows: [], ...this.#behindOf(aggregateUlid) };
            }

            this.ctx.storage.sql.exec('UPDATE deliveries SET lease = ?, lease_until = ? WHERE aggregate_ulid = ?', token, now + LEASE_MS, aggregateUlid);

            return { claimed: true, delivered: row.delivered, rows: this.#rowsAfter(aggregateUlid, row.delivered), ...this.#behindOf(aggregateUlid) };
        });
    }

    /**
     * Takes the lease of one consumer that is behind for one aggregate, for its catch-up. Without force, the
     * retry time of the row must be past. Returns the events after the position of the consumer, up to the
     * delivery cursor. finished: the consumer was at the cursor, and the row is gone. With aggregateTypes,
     * the stored aggregate type must be one of these names. Else the result has mismatch, and nothing changes.
     */
    claimBehind(aggregateUlid, consumer, token, force = false, aggregateTypes = undefined) {
        if (!this.#tables(false)) {
            return { claimed: false, rows: [] };
        }

        return this.ctx.storage.transactionSync(() => {
            const mismatch = this.#mismatch(aggregateUlid, aggregateTypes);

            if (mismatch) {
                return { claimed: false, mismatch, rows: [] };
            }

            const row = this.#behindRow(aggregateUlid, consumer);

            if (!row) {
                return { claimed: false, rows: [] };
            }

            const now = Date.now();
            const leased = row.lease !== null && row.lease_until > now && row.lease !== token;

            if (this.#isForgotten(aggregateUlid)) {
                if (!leased) {
                    this.#deleteBehind(aggregateUlid, consumer);
                }

                return { claimed: false, rows: [] };
            }

            if (leased || this.#isPaused(consumer)) {
                return { claimed: false, busy: true, rows: [] };
            }

            if (!force && row.retry_at > now && row.lease !== token) {
                return { claimed: false, waiting: true, retryAt: row.retry_at, rows: [] };
            }

            const cursor = this.#cursor(aggregateUlid);

            if (row.position >= cursor) {
                // A delivery that runs now leaves the consumer out. Thus the row stays until that delivery ends.
                if (this.#sharedLeaseActive(aggregateUlid, now)) {
                    return { claimed: false, busy: true, rows: [] };
                }

                this.#deleteBehind(aggregateUlid, consumer);
                return { claimed: true, finished: true, position: row.position, rows: [] };
            }

            this.ctx.storage.sql.exec(
                'UPDATE behind SET lease = ?, lease_until = ? WHERE aggregate_ulid = ? AND consumer = ?',
                token,
                now + LEASE_MS,
                aggregateUlid,
                consumer,
            );

            return { claimed: true, position: row.position, rows: this.#rowsBetween(aggregateUlid, row.position, cursor) };
        });
    }

    /**
     * Records the progress of a catch-up: the consumer has the events up to position. With an error, the
     * catch-up failed at the event after position: the lease is free, and the retry time moves.
     * Without an error, it returns the next events up to the delivery cursor. finished: the row is gone.
     */
    ackBehind(aggregateUlid, consumer, token, position, error = undefined) {
        if (!Number.isInteger(position) || position < 0) {
            throw new TypeError(`durable-events: ackBehind() needs a position that is an integer of 0 or more, not ${position}.`);
        }

        if (error !== undefined) {
            checkError(error);
        }

        if (!this.#tables(false)) {
            return { owned: false, rows: [] };
        }

        const sql = this.ctx.storage.sql;

        return this.ctx.storage.transactionSync(() => {
            const row = this.#behindRow(aggregateUlid, consumer);

            if (!row || row.lease !== token) {
                return { owned: false, rows: [] };
            }

            if (this.#isForgotten(aggregateUlid)) {
                this.#deleteBehind(aggregateUlid, consumer);
                return { owned: false, rows: [] };
            }

            const now = Date.now();
            const moved = position > row.position;
            const newPosition = Math.max(row.position, position);

            if (error !== undefined) {
                // attempts counts the failures at the same event. It starts again when the position moves.
                const attempts = moved ? 1 : row.attempts + 1;

                sql.exec(
                    `UPDATE behind SET position = ?, attempts = ?, retry_at = ?, failed_at = ?, error = ?, lease = NULL, lease_until = 0
                    WHERE aggregate_ulid = ? AND consumer = ?`,
                    newPosition,
                    attempts,
                    now + retryDelay(attempts),
                    new Date(now).toISOString(),
                    errorText(error),
                    aggregateUlid,
                    consumer,
                );

                return { owned: true, rows: [] };
            }

            // A rebuild pauses the consumer: the catch-up gets no next page, and the lease is free. Thus no page of
            // this catch-up reaches the consumer after the wait of the rebuild.
            if (this.#isPaused(consumer)) {
                sql.exec(
                    `UPDATE behind SET position = ?, error = CASE WHEN ? THEN NULL ELSE error END, lease = NULL, lease_until = 0
                    WHERE aggregate_ulid = ? AND consumer = ?`,
                    newPosition,
                    moved ? 1 : 0,
                    aggregateUlid,
                    consumer,
                );

                return { owned: true, rows: [] };
            }

            const cursor = this.#cursor(aggregateUlid);

            if (newPosition >= cursor) {
                if (!this.#sharedLeaseActive(aggregateUlid, now)) {
                    this.#deleteBehind(aggregateUlid, consumer);
                    return { owned: true, finished: true, rows: [] };
                }

                // A delivery runs now and leaves the consumer out. The next catch-up continues after that delivery.
                sql.exec(
                    `UPDATE behind SET position = ?, retry_at = ?, error = CASE WHEN ? THEN NULL ELSE error END, lease = NULL, lease_until = 0
                    WHERE aggregate_ulid = ? AND consumer = ?`,
                    newPosition,
                    now,
                    moved ? 1 : 0,
                    aggregateUlid,
                    consumer,
                );

                return { owned: true, rows: [] };
            }

            // The consumer passed the event of the last error. Thus the error does not describe the row any more.
            sql.exec(
                `UPDATE behind SET position = ?, error = CASE WHEN ? THEN NULL ELSE error END, lease_until = ?
                WHERE aggregate_ulid = ? AND consumer = ?`,
                newPosition,
                moved ? 1 : 0,
                now + LEASE_MS,
                aggregateUlid,
                consumer,
            );

            return { owned: true, rows: this.#rowsBetween(aggregateUlid, newPosition, cursor) };
        });
    }

    /**
     * Returns the consumers that are behind and can start a catch-up: with a past retry time (or each one, with
     * force), without an active lease, of the given consumer names. The oldest retry time first.
     */
    dueBehind(limit = 100, consumers = [], force = false) {
        checkLimit(limit);

        if (!Array.isArray(consumers) || !consumers.every((name) => typeof name === 'string')) {
            throw new TypeError('durable-events: dueBehind() needs an array of consumer names.');
        }

        if (!this.#tables(false) || consumers.length === 0) {
            return [];
        }

        const now = Date.now();
        const sql = this.ctx.storage.sql;

        // A catch-up that stopped before its last report can leave a row of a forgotten aggregate. Nothing else reads it.
        sql.exec(
            `DELETE FROM behind WHERE (lease IS NULL OR lease_until <= ?)
                AND EXISTS (SELECT 1 FROM forgotten f WHERE f.aggregate_ulid = behind.aggregate_ulid)`,
            now,
        );

        // Up to limit rows for each consumer: the old rows of one failing consumer do not hide the rows of the others.
        return sql.exec(
            `SELECT aggregateUlid, consumer, aggregateType FROM (
                SELECT b.aggregate_ulid AS aggregateUlid, b.consumer AS consumer, b.retry_at AS retryAt,
                    (SELECT e.aggregate_type FROM events e WHERE e.aggregate_ulid = b.aggregate_ulid ORDER BY e.version DESC LIMIT 1) AS aggregateType,
                    ROW_NUMBER() OVER (PARTITION BY b.consumer ORDER BY b.retry_at, b.aggregate_ulid) AS n
                FROM behind b
                WHERE b.consumer IN (SELECT value FROM json_each(?))
                    AND (? OR b.retry_at <= ?)
                    AND (b.lease IS NULL OR b.lease_until <= ?)
                    AND NOT EXISTS (SELECT 1 FROM forgotten f WHERE f.aggregate_ulid = b.aggregate_ulid)
                    AND NOT EXISTS (SELECT 1 FROM rebuilds r WHERE r.consumer = b.consumer)
            )
            WHERE n <= ?
            ORDER BY retryAt, aggregateUlid, consumer`,
            JSON.stringify(consumers),
            force ? 1 : 0,
            now,
            now,
            limit,
        ).toArray();
    }

    /**
     * Returns one page of the consumers that are behind, and of the stopped deliveries (consumer null),
     * without payloads. For an operator: each row has the failed event and the last error.
     */
    listBehind(consumer = null, limit = 50, after = null) {
        checkLimit(limit);

        if (consumer !== null && typeof consumer !== 'string') {
            throw new TypeError('durable-events: listBehind() needs a consumer name or null.');
        }

        if (after !== null && !(Array.isArray(after) && after.length === 2 && after.every((part) => typeof part === 'string'))) {
            throw new TypeError('durable-events: listBehind() needs "after" as [consumer, aggregateUlid] or null.');
        }

        if (!this.#tables(false)) {
            return { rows: [], next: null };
        }

        const sql = this.ctx.storage.sql;
        const now = Date.now();

        // The stopped deliveries have the consumer key '', thus they come first.
        const rows = sql.exec(
            `SELECT * FROM (
                SELECT '' AS consumer_key, d.aggregate_ulid, d.delivered AS position, NULL AS attempts, NULL AS retry_at,
                    d.failed_at AS since, d.failed_at, d.error
                FROM deliveries d
                WHERE (d.lease IS NULL OR d.lease_until <= ?)
                UNION ALL
                SELECT b.consumer, b.aggregate_ulid, b.position, b.attempts, b.retry_at, b.since, b.failed_at, b.error
                FROM behind b
            ) r
            WHERE NOT EXISTS (SELECT 1 FROM forgotten f WHERE f.aggregate_ulid = r.aggregate_ulid)
                AND (? IS NULL OR r.consumer_key = ?)
                AND (? IS NULL OR (r.consumer_key, r.aggregate_ulid) > (?, ?))
            ORDER BY r.consumer_key, r.aggregate_ulid
            LIMIT ?`,
            now,
            consumer,
            consumer,
            after === null ? null : 1,
            after?.[0] ?? null,
            after?.[1] ?? null,
            limit + 1,
        ).toArray();

        const more = rows.length > limit;
        const list = rows.slice(0, limit).map((row) => {
            const failed = sql.exec(
                'SELECT event_ulid, type, sequence, aggregate_type FROM events WHERE aggregate_ulid = ? AND version = ?',
                row.aggregate_ulid,
                row.position + 1,
            ).toArray()[0];

            return {
                consumer: row.consumer_key === '' ? null : row.consumer_key,
                aggregateUlid: row.aggregate_ulid,
                aggregateType: failed?.aggregate_type ?? null,
                position: row.position,
                failedVersion: row.position + 1,
                eventUlid: failed?.event_ulid ?? null,
                type: failed?.type ?? null,
                sequence: failed?.sequence ?? null,
                attempts: row.attempts,
                retryAt: row.retry_at === null ? null : new Date(row.retry_at).toISOString(),
                since: row.since,
                failedAt: row.failed_at,
                error: row.error === null ? null : JSON.parse(row.error),
            };
        });

        const lastRow = list.at(-1);

        return { rows: list, next: more ? [lastRow.consumer ?? '', lastRow.aggregateUlid] : null };
    }

    /**
     * Skips one event: the event after the position of a consumer that is behind, or, without a consumer, the
     * event after the cursor of a stopped delivery. Refuses while a lease is active (busy).
     */
    skip(aggregateUlid, version, consumer = null) {
        if (!Number.isInteger(version) || version < 1) {
            throw new TypeError(`durable-events: skip() needs a version that is an integer of 1 or more, not ${version}.`);
        }

        if (consumer !== null && typeof consumer !== 'string') {
            throw new TypeError('durable-events: skip() needs a consumer name or null.');
        }

        if (!this.#tables(false)) {
            return { skipped: false, position: null };
        }

        const sql = this.ctx.storage.sql;

        return this.ctx.storage.transactionSync(() => {
            const now = Date.now();
            const row = consumer === null ? this.#delivery(aggregateUlid) : this.#behindRow(aggregateUlid, consumer);
            const position = consumer === null ? row?.delivered : row?.position;

            if (!row || this.#isForgotten(aggregateUlid)) {
                return { skipped: false, position: null };
            }

            // A retry after a lost response finds the event skipped already.
            if (position >= version) {
                return { skipped: false, position };
            }

            if (version !== position + 1 || version > lastVersion(sql, aggregateUlid)) {
                return { skipped: false, position, next: false };
            }

            // For a consumer: an event after the delivery cursor did not go to the other consumers yet, and this
            // consumer did not fail at it. The delivery that runs now moves the cursor.
            if ((row.lease !== null && row.lease_until > now) || (consumer !== null && version > this.#cursor(aggregateUlid))) {
                return { skipped: false, position, busy: true };
            }

            if (consumer === null) {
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
            }

            if (version >= this.#cursor(aggregateUlid) && !this.#sharedLeaseActive(aggregateUlid, now)) {
                this.#deleteBehind(aggregateUlid, consumer);
            } else {
                sql.exec(
                    `UPDATE behind SET position = ?, attempts = 1, retry_at = ?, error = NULL, lease = NULL, lease_until = 0
                    WHERE aggregate_ulid = ? AND consumer = ?`,
                    version,
                    now,
                    aggregateUlid,
                    consumer,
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
     *
     * With a filter, the page has only the matching rows. The next call starts after scannedTo, the last
     * sequence that this call examined. complete is true when no sequence up to the end is left to examine.
     */
    readAll(afterSequence = 0, limit = 1000, filter = undefined) {
        checkLimit(limit);

        if (!this.#tables(false)) {
            return { rows: [], complete: true, scannedTo: afterSequence, rebuilding: [] };
        }

        if (filter === undefined) {
            const result = page(this.ctx.storage.sql.exec(
                `SELECT sequence, aggregate_ulid, ${COLUMNS} FROM events e
                WHERE sequence > ? AND NOT EXISTS (SELECT 1 FROM forgotten f WHERE f.aggregate_ulid = e.aggregate_ulid)
                ORDER BY sequence
                LIMIT ?`,
                afterSequence,
                limit + 1,
            ), limit);

            return { ...result, scannedTo: result.rows.at(-1)?.sequence ?? afterSequence, rebuilding: this.#rebuilding() };
        }

        return { ...this.#readFiltered(afterSequence, limit, checkFilter(filter)), rebuilding: this.#rebuilding() };
    }

    /**
     * Erases the payloads of all events of an aggregate. The versions stay, thus the aggregate cannot start again.
     * With aggregateTypes, the stored aggregate type must be one of these names.
     * activeLease is the token of a delivery that runs now. That delivery stops at its next ack().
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
            sql.exec("UPDATE events SET payload = '{}' WHERE aggregate_ulid = ?", aggregateUlid);
            sql.exec('INSERT OR IGNORE INTO forgotten (aggregate_ulid, forgotten_at) VALUES (?, ?)', aggregateUlid, new Date().toISOString());

            // activeLease is for a Worker of version 0.3. activeLeases also has the leases of the catch-ups.
            const activeLease = this.#forgetDelivery(aggregateUlid);

            return { forgotten: true, events: count, activeLease, activeLeases: this.#activeLeases(aggregateUlid, activeLease) };
        });
    }

    /**
     * Returns the token of the delivery that runs now for a forgotten aggregate, or null.
     * forget() of a Worker of version 0.3 calls it until the delivery ends.
     */
    activeLease(aggregateUlid) {
        if (!this.#tables(false)) {
            return null;
        }

        return this.ctx.storage.transactionSync(() => this.#forgetDelivery(aggregateUlid));
    }

    /**
     * Returns the tokens of the delivery and of the catch-ups that run now for a forgotten aggregate.
     * forget() calls it until they end.
     */
    activeLeases(aggregateUlid) {
        if (!this.#tables(false)) {
            return [];
        }

        return this.ctx.storage.transactionSync(() => this.#activeLeases(aggregateUlid, this.#forgetDelivery(aggregateUlid)));
    }

    /**
     * Starts the rebuild of a consumer: the live deliveries of this instance leave it out from now on.
     * With reset, the rebuild calls reset() of the consumer before the first event. A second call for a
     * rebuild that runs changes nothing.
     */
    startRebuild(consumer, reset = false) {
        checkName(consumer);
        this.#tables(true);

        return this.ctx.storage.transactionSync(() => {
            const row = this.#rebuild(consumer);

            if (row) {
                return { started: false, phase: row.phase, position: row.position };
            }

            const now = Date.now();
            this.ctx.storage.sql.exec(
                'INSERT INTO rebuilds (consumer, phase, started_at, position, reset) VALUES (?, ?, ?, 0, ?)',
                consumer,
                'pausing',
                now,
                reset ? 1 : 0,
            );

            return { started: true, phase: 'pausing', position: 0, readyAt: now + PAUSE_MS };
        });
    }

    /**
     * Takes the lease of a rebuild. In phase 'pausing', after the wait, the caller runs reset() if the result
     * has reset: true, and then calls rebuildAck(). In phase 'running', the result has the next page.
     * finished: no event is left, and the pause is over.
     */
    rebuildClaim(consumer, token, limit = REBUILD_PAGE) {
        checkName(consumer);
        checkLimit(limit);

        if (!this.#tables(false)) {
            return { claimed: false, missing: true, rows: [] };
        }

        return this.ctx.storage.transactionSync(() => {
            const row = this.#rebuild(consumer);
            const now = Date.now();

            if (!row) {
                return { claimed: false, missing: true, rows: [] };
            }

            if (row.lease !== null && row.lease_until > now && row.lease !== token) {
                return { claimed: false, busy: true, position: row.position, rows: [] };
            }

            if (row.phase === 'pausing' && now < row.started_at + PAUSE_MS) {
                return { claimed: false, waiting: true, readyAt: row.started_at + PAUSE_MS, position: row.position, rows: [] };
            }

            this.ctx.storage.sql.exec('UPDATE rebuilds SET lease = ?, lease_until = ? WHERE consumer = ?', token, now + LEASE_MS, consumer);

            if (row.phase === 'pausing') {
                return { claimed: true, phase: 'pausing', reset: row.reset === 1, position: row.position, rows: [], pendingForget: [] };
            }

            return this.#rebuildPage(consumer, row.position, limit, {
                claimed: true,
                phase: 'running',
                position: row.position,
                pendingForget: parsePending(row.pending_forget),
            });
        });
    }

    /**
     * Records the progress of a rebuild: the consumer has the events up to position, after it handled them.
     * In phase 'pausing', the first call starts phase 'running' and deletes the rows of the consumer in the
     * table behind. With failure, the lease is free. With release, the lease is free, and there is no next page.
     * ulids: the aggregates of the page. The ones that forget() erased go to pending_forget in the same transaction
     * as the position. forgotDone: the aggregates of pendingForget for which the caller called forget() again.
     * The result has pendingForget, the list that the caller must call forget() for. missing: there is no rebuild.
     */
    rebuildAck(consumer, token, { position, ulids = [], forgotDone = [], failure = undefined, release = false, limit = REBUILD_PAGE } = {}) {
        checkName(consumer);
        checkLimit(limit);

        if (!Number.isInteger(position) || position < 0) {
            throw new TypeError(`durable-events: rebuildAck() needs a position that is an integer of 0 or more, not ${position}.`);
        }

        for (const [key, list] of [['ulids', ulids], ['forgotDone', forgotDone]]) {
            if (!Array.isArray(list) || !list.every((value) => typeof value === 'string')) {
                throw new TypeError(`durable-events: rebuildAck() needs "${key}" as an array of aggregate ULIDs.`);
            }
        }

        if (failure !== undefined) {
            if (!Number.isInteger(failure?.sequence) || failure.sequence < 1) {
                throw new TypeError('durable-events: the failure of rebuildAck() needs the sequence of the failed event.');
            }

            checkError(failure.error);
        }

        if (!this.#tables(false)) {
            return { owned: false, missing: true, rows: [], pendingForget: [] };
        }

        const sql = this.ctx.storage.sql;

        return this.ctx.storage.transactionSync(() => {
            const row = this.#rebuild(consumer);
            const forgotten = ulids.length === 0 ? [] : sql.exec(
                `SELECT f.aggregate_ulid AS aggregateUlid,
                    (SELECT e.aggregate_type FROM events e WHERE e.aggregate_ulid = f.aggregate_ulid ORDER BY e.version DESC LIMIT 1) AS aggregateType
                FROM forgotten f WHERE f.aggregate_ulid IN (SELECT value FROM json_each(?))`,
                JSON.stringify(ulids),
            ).toArray();

            // A retry of the last report after a lost response finds no row: the rebuild ended.
            if (!row) {
                return { owned: false, missing: true, rows: [], pendingForget: forgotten };
            }

            if (row.lease !== token) {
                return { owned: false, rows: [], pendingForget: forgotten };
            }

            const newPosition = Math.max(row.position, position);
            const pending = parsePending(row.pending_forget).filter((item) => !forgotDone.includes(item.aggregateUlid));

            for (const item of forgotten) {
                if (!pending.some((other) => other.aggregateUlid === item.aggregateUlid)) {
                    pending.push(item);
                }
            }

            const pendingText = pending.length === 0 ? null : JSON.stringify(pending);

            // A failed reset() frees the lease and keeps phase 'pausing'. Thus the next call runs reset() again.
            if (row.phase === 'pausing' && (failure !== undefined || release)) {
                sql.exec('UPDATE rebuilds SET lease = NULL, lease_until = 0 WHERE consumer = ?', consumer);
                return { owned: true, rows: [], pendingForget: pending };
            }

            if (row.phase === 'pausing') {
                // The rebuild gives all events. Thus the positions of this consumer in the table behind end here.
                sql.exec('DELETE FROM behind WHERE consumer = ?', consumer);
                sql.exec("UPDATE rebuilds SET phase = 'running' WHERE consumer = ?", consumer);
            }

            if (failure !== undefined) {
                sql.exec(
                    `UPDATE rebuilds SET position = ?, failed_sequence = ?, error = ?, pending_forget = ?, lease = NULL, lease_until = 0
                    WHERE consumer = ?`,
                    newPosition,
                    failure.sequence,
                    errorText(failure.error),
                    pendingText,
                    consumer,
                );

                return { owned: true, rows: [], pendingForget: pending };
            }

            if (release) {
                sql.exec(
                    'UPDATE rebuilds SET position = ?, pending_forget = ?, lease = NULL, lease_until = 0 WHERE consumer = ?',
                    newPosition,
                    pendingText,
                    consumer,
                );

                return { owned: true, rows: [], pendingForget: pending };
            }

            sql.exec(
                'UPDATE rebuilds SET position = ?, failed_sequence = NULL, error = NULL, pending_forget = ?, lease_until = ? WHERE consumer = ?',
                newPosition,
                pendingText,
                Date.now() + LEASE_MS,
                consumer,
            );

            return this.#rebuildPage(consumer, newPosition, limit, { owned: true, position: newPosition, pendingForget: pending });
        });
    }

    /**
     * Skips the failed event of a rebuild. The sequence must be the failed sequence that the rebuild recorded.
     */
    rebuildSkip(consumer, sequence) {
        checkName(consumer);

        if (!this.#tables(false)) {
            return { skipped: false };
        }

        return this.ctx.storage.transactionSync(() => {
            const row = this.#rebuild(consumer);

            // A retry after a lost response finds the event skipped already.
            if (row && row.failed_sequence === null && row.position >= sequence) {
                return { skipped: true };
            }

            if (!row || row.failed_sequence !== sequence || (row.lease !== null && row.lease_until > Date.now())) {
                return { skipped: false, failedSequence: row?.failed_sequence ?? null };
            }

            this.ctx.storage.sql.exec(
                'UPDATE rebuilds SET position = ?, failed_sequence = NULL, error = NULL WHERE consumer = ?',
                Math.max(row.position, sequence),
                consumer,
            );

            return { skipped: true };
        });
    }

    /**
     * Returns the size of the database in bytes, the last sequence number, and the number of aggregates
     * with events to deliver. For a warning before the instance is full (SQLITE_FULL).
     */
    stats() {
        const sql = this.ctx.storage.sql;
        const stats = { databaseSize: sql.databaseSize, lastSequence: 0, pendingDeliveries: 0, behind: 0, oldestBehindSince: null, rebuilding: [] };

        if (!this.#tables(false)) {
            return stats;
        }

        stats.lastSequence = sql.exec('SELECT COALESCE(MAX(sequence), 0) AS value FROM events').one().value;
        stats.pendingDeliveries = sql.exec('SELECT COUNT(*) AS value FROM deliveries').one().value;

        const behind = sql.exec(
            `SELECT COUNT(*) AS count, MIN(since) AS since FROM behind b
            WHERE NOT EXISTS (SELECT 1 FROM forgotten f WHERE f.aggregate_ulid = b.aggregate_ulid)`,
        ).one();

        stats.behind = behind.count;
        stats.oldestBehindSince = behind.since;
        stats.rebuilding = this.#rebuilding();

        return stats;
    }

    // Gives the lease to the token if the lease is free, expired, or the lease of the token already.
    #lease(aggregateUlid, token, expectedVersion) {
        const sql = this.ctx.storage.sql;
        const row = this.#delivery(aggregateUlid);
        const now = Date.now();

        if (!row) {
            // Without a row, the events before the batch are delivered. The batch itself is not: an earlier try
            // without a token (no consumers, or an event store of version 0.2) can have stored it. If a delivery
            // got the batch already, the consumers get it again: delivery is at least once.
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

    // The consumers that are behind for an aggregate: all of them (the delivery leaves them out), and the
    // ones whose catch-up can start now.
    #behindOf(aggregateUlid) {
        const now = Date.now();
        const sql = this.ctx.storage.sql;
        const paused = sql.exec('SELECT consumer FROM rebuilds').toArray().map((row) => row.consumer);
        const rows = sql.exec(
            'SELECT consumer, retry_at, lease, lease_until FROM behind WHERE aggregate_ulid = ? ORDER BY consumer',
            aggregateUlid,
        ).toArray();

        return {
            // A consumer that a rebuild pauses gets no live events. The rebuild gives them.
            behind: [...new Set([...rows.map((row) => row.consumer), ...paused])],
            due: rows
                .filter((row) => row.retry_at <= now && (row.lease === null || row.lease_until <= now) && !paused.includes(row.consumer))
                .map((row) => row.consumer),
        };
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

    #rebuild(consumer) {
        return this.ctx.storage.sql.exec(
            'SELECT phase, started_at, position, reset, lease, lease_until, failed_sequence, pending_forget FROM rebuilds WHERE consumer = ?',
            consumer,
        ).toArray()[0];
    }

    #rebuilding() {
        return this.ctx.storage.sql.exec('SELECT consumer FROM rebuilds ORDER BY consumer').toArray().map((row) => row.consumer);
    }

    #isPaused(consumer) {
        return this.ctx.storage.sql.exec('SELECT 1 FROM rebuilds WHERE consumer = ?', consumer).toArray().length > 0;
    }

    // The next page of a rebuild after a sequence number. Without rows, the rebuild is complete: the row goes
    // away in this transaction, thus each later event gets its live delivery to the consumer.
    #rebuildPage(consumer, position, limit, result) {
        const rows = page(this.ctx.storage.sql.exec(
            `SELECT sequence, aggregate_ulid, ${COLUMNS} FROM events e
            WHERE sequence > ? AND NOT EXISTS (SELECT 1 FROM forgotten f WHERE f.aggregate_ulid = e.aggregate_ulid)
            ORDER BY sequence
            LIMIT ?`,
            position,
            Math.min(limit, REBUILD_PAGE) + 1,
        ), Math.min(limit, REBUILD_PAGE)).rows;

        if (rows.length === 0) {
            // The rebuild ends only after rebuild() called forget() for each aggregate of pending_forget.
            if (result.pendingForget.length > 0) {
                return { ...result, rows: [] };
            }

            this.ctx.storage.sql.exec('DELETE FROM rebuilds WHERE consumer = ?', consumer);
            return { ...result, finished: true, rows: [] };
        }

        return { ...result, rows };
    }

    #behindRow(aggregateUlid, consumer) {
        return this.ctx.storage.sql.exec(
            'SELECT position, attempts, retry_at, lease, lease_until FROM behind WHERE aggregate_ulid = ? AND consumer = ?',
            aggregateUlid,
            consumer,
        ).toArray()[0];
    }

    #deleteBehind(aggregateUlid, consumer) {
        this.ctx.storage.sql.exec('DELETE FROM behind WHERE aggregate_ulid = ? AND consumer = ?', aggregateUlid, consumer);
    }

    // A row for each failed consumer of a batch. An existing row keeps its older position.
    #addBehind(aggregateUlid, failures, delivered, deliveredVersion) {
        const now = Date.now();
        const time = new Date(now).toISOString();

        for (const { consumer, position, error } of failures) {
            if (position < delivered || position >= deliveredVersion) {
                throw new TypeError(`durable-events: the position ${position} of ${consumer} is not in the delivered batch.`);
            }

            this.ctx.storage.sql.exec(
                `INSERT INTO behind (aggregate_ulid, consumer, position, attempts, retry_at, since, failed_at, error)
                VALUES (?, ?, ?, 1, ?, ?, ?, ?)
                ON CONFLICT (aggregate_ulid, consumer) DO NOTHING`,
                aggregateUlid,
                consumer,
                position,
                now + retryDelay(1),
                time,
                time,
                error === undefined ? null : errorText(error),
            );
        }
    }

    // The delivery cursor of an aggregate: all consumers that are not behind have the events up to this version.
    #cursor(aggregateUlid) {
        return this.#delivery(aggregateUlid)?.delivered ?? lastVersion(this.ctx.storage.sql, aggregateUlid);
    }

    #sharedLeaseActive(aggregateUlid, now) {
        const row = this.#delivery(aggregateUlid);
        return row !== undefined && row.lease !== null && row.lease_until > now;
    }

    // The tokens of the active leases of a forgotten aggregate. Deletes the rows of the catch-ups that do not run.
    #activeLeases(aggregateUlid, deliveryLease) {
        const now = Date.now();
        const sql = this.ctx.storage.sql;
        const leases = sql.exec(
            'SELECT lease FROM behind WHERE aggregate_ulid = ? AND lease IS NOT NULL AND lease_until > ?',
            aggregateUlid,
            now,
        ).toArray().map((row) => row.lease);

        sql.exec('DELETE FROM behind WHERE aggregate_ulid = ? AND (lease IS NULL OR lease_until <= ?)', aggregateUlid, now);

        return deliveryLease === null ? leases : [deliveryLease, ...leases];
    }

    // One page of events after a version, up to and including a last version.
    #rowsBetween(aggregateUlid, afterVersion, untilVersion) {
        return page(this.ctx.storage.sql.exec(
            `SELECT ${COLUMNS} FROM events WHERE aggregate_ulid = ? AND version > ? AND version <= ? ORDER BY version LIMIT ?`,
            aggregateUlid,
            afterVersion,
            untilVersion,
            DELIVERY_PAGE + 1,
        ), DELIVERY_PAGE).rows;
    }

    #rowsAfter(aggregateUlid, version) {
        return page(this.ctx.storage.sql.exec(
            `SELECT ${COLUMNS} FROM events WHERE aggregate_ulid = ? AND version > ? ORDER BY version LIMIT ?`,
            aggregateUlid,
            version,
            DELIVERY_PAGE + 1,
        ), DELIVERY_PAGE).rows;
    }

    #readFiltered(afterSequence, limit, filter) {
        const sql = this.ctx.storage.sql;
        const last = sql.exec('SELECT COALESCE(MAX(sequence), 0) AS value FROM events').one().value;
        const end = Math.min(filter.until ?? last, last);

        if (afterSequence >= end || (filter.aggregateUlid !== undefined && this.#isForgotten(filter.aggregateUlid))) {
            return { rows: [], complete: true, scannedTo: Math.max(afterSequence, end) };
        }

        // One aggregate uses the index UNIQUE (aggregate_ulid, version). In one aggregate, the version order
        // is the order of storage. Without an aggregate, a filter on types or time has no index.
        const indexed = filter.aggregateUlid !== undefined;
        const windowEnd = indexed ? end : Math.min(afterSequence + SCAN_WINDOW, end);
        const conditions = ['sequence > ?', 'sequence <= ?'];
        const values = [afterSequence, windowEnd];

        if (indexed) {
            conditions.push('aggregate_ulid = ?');
            values.push(filter.aggregateUlid);
        } else {
            conditions.push('NOT EXISTS (SELECT 1 FROM forgotten f WHERE f.aggregate_ulid = e.aggregate_ulid)');
        }

        if (filter.types !== undefined) {
            conditions.push('type IN (SELECT value FROM json_each(?))');
            values.push(JSON.stringify(filter.types));
        }

        if (filter.createdFrom !== undefined) {
            conditions.push('created_at >= ?');
            values.push(filter.createdFrom);
        }

        if (filter.createdBefore !== undefined) {
            conditions.push('created_at < ?');
            values.push(filter.createdBefore);
        }

        const result = page(sql.exec(
            `SELECT sequence, aggregate_ulid, ${COLUMNS} FROM events e
            WHERE ${conditions.join(' AND ')}
            ORDER BY ${indexed ? 'version' : 'sequence'}
            LIMIT ?`,
            ...values,
            limit + 1,
        ), limit);

        // The page stopped at the row limit or at the byte limit: the next call starts after the last row.
        if (!result.complete) {
            return { rows: result.rows, complete: false, scannedTo: result.rows.at(-1).sequence };
        }

        return { rows: result.rows, complete: windowEnd >= end, scannedTo: windowEnd };
    }

    #isForgotten(aggregateUlid) {
        return this.ctx.storage.sql.exec('SELECT 1 FROM forgotten WHERE aggregate_ulid = ?', aggregateUlid).toArray().length > 0;
    }

    // Makes the tables if create is true, and changes the tables of older versions. Returns false if there is no events table.
    #tables(create) {
        if (this.#ready) {
            return true;
        }

        const sql = this.ctx.storage.sql;
        const tables = new Set(sql.exec("SELECT name FROM sqlite_master WHERE type = 'table'").toArray().map(({ name }) => name));

        if (!tables.has('events')) {
            if (!create) {
                return false;
            }

            sql.exec(EVENTS_TABLE);
        } else if (!sql.exec('PRAGMA table_info(events)').toArray().some((column) => column.name === 'schema_version')) {
            // A table of version 0.1 has no schema_version column. Its events have schema version 1.
            sql.exec('ALTER TABLE events ADD COLUMN schema_version INTEGER NOT NULL DEFAULT 1');
        }

        // Version 0.2 has no deliveries table. Without a row, all its events count as delivered.
        if (!tables.has('deliveries')) {
            sql.exec(DELIVERIES_TABLE);
        }

        if (!tables.has('forgotten')) {
            sql.exec(FORGOTTEN_TABLE);
        }

        // Version 0.3 has no tables behind and rebuilds, and its deliveries table has no error columns.
        if (!tables.has('behind')) {
            sql.exec(BEHIND_TABLE);
        }

        if (!tables.has('rebuilds')) {
            sql.exec(REBUILDS_TABLE);
        }

        if (!sql.exec('PRAGMA table_info(deliveries)').toArray().some((column) => column.name === 'error')) {
            sql.exec('ALTER TABLE deliveries ADD COLUMN error TEXT');
            sql.exec('ALTER TABLE deliveries ADD COLUMN failed_at TEXT');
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
        bytes += 2 * row.payload.length + 1024;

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

        if (event.schemaVersion !== undefined && !(Number.isInteger(event.schemaVersion) && event.schemaVersion >= 1)) {
            throw new TypeError(`durable-events: event ${index} of the batch has schema version ${event.schemaVersion}. A schema version is an integer of 1 or more.`);
        }
    }
}

// The report of ack(): the consumers that failed in the batch, and the error of a stopped delivery.
function checkReport(report) {
    if (report === undefined || report === null) {
        return;
    }

    if (typeof report !== 'object') {
        throw new TypeError('durable-events: the report of ack() must be an object.');
    }

    if (report.behind !== undefined) {
        if (!Array.isArray(report.behind)) {
            throw new TypeError('durable-events: report.behind of ack() must be an array.');
        }

        for (const item of report.behind) {
            if (typeof item?.consumer !== 'string' || item.consumer === '' || !Number.isInteger(item.position) || item.position < 0) {
                throw new TypeError('durable-events: each item of report.behind needs a consumer name and a position.');
            }

            if (item.error !== undefined) {
                checkError(item.error);
            }
        }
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

function retryDelay(attempts) {
    return Math.min(RETRY_MS * 2 ** (attempts - 1), MAX_RETRY_MS);
}

// replay() sends a filter that passed its checks. These checks stop an error in a script that calls readAll() itself.
function checkFilter(filter) {
    if (filter === null || typeof filter !== 'object') {
        throw new TypeError('durable-events: the filter of readAll() must be an object.');
    }

    const { types, aggregateUlid, until, createdFrom, createdBefore } = filter;

    if (types !== undefined && !(Array.isArray(types) && types.length > 0 && types.every((type) => typeof type === 'string'))) {
        throw new TypeError('durable-events: the filter "types" must be an array of event names.');
    }

    for (const [key, value] of [['aggregateUlid', aggregateUlid], ['createdFrom', createdFrom], ['createdBefore', createdBefore]]) {
        if (value !== undefined && typeof value !== 'string') {
            throw new TypeError(`durable-events: the filter "${key}" must be a string.`);
        }
    }

    if (until !== undefined && !(Number.isInteger(until) && until >= 0)) {
        throw new TypeError(`durable-events: the filter "until" must be an integer of 0 or more, not ${until}.`);
    }

    return { types, aggregateUlid, until, createdFrom, createdBefore };
}

function parsePending(text) {
    return text === null || text === undefined ? [] : JSON.parse(text);
}

function checkName(consumer) {
    if (typeof consumer !== 'string' || consumer === '') {
        throw new TypeError('durable-events: a rebuild needs a consumer name.');
    }
}

function checkLimit(limit) {
    if (!Number.isInteger(limit) || limit < 1) {
        throw new TypeError(`durable-events: the limit must be an integer of 1 or more, not ${limit}.`);
    }
}
