/**
 * The base class of all errors that the library throws. Use `code` to select an action:
 *
 * - INVALID_ULID: the ULID is not valid.
 * - AGGREGATE_TYPE_MISMATCH: the ULID belongs to an aggregate of another class.
 * - AGGREGATE_FORGOTTEN: forget() erased the aggregate.
 * - PAYLOAD_TOO_LARGE: the payload of an event is too large for the event store.
 * - UNKNOWN_EVENT: this code cannot load a stored event, for example an event from newer code.
 * - CONCURRENCY: a ConcurrencyError.
 * - CONSUMER_FAILED: a ConsumerError.
 * - USAGE: an error in the code, in the configuration, or in the stored data. A retry does not repair it.
 */
export class DurableEventsError extends Error {
    constructor(code, message, options) {
        super(message, options);
        this.name = 'DurableEventsError';
        this.code = code;
    }
}

/**
 * Another request stored events for the same aggregate first. Load the aggregate again.
 */
export class ConcurrencyError extends DurableEventsError {
    constructor({ aggregateType, aggregateUlid, expectedVersion, actualVersion, storedEvents = [] }) {
        const stored = [
            'No new event is stored. ',
            'The first new event is stored, and the other new events are not. ',
        ][storedEvents.length] ?? `The first ${storedEvents.length} new events are stored, and the other new events are not. `;

        super(
            'CONCURRENCY',
            `durable-events: ${aggregateType} ${aggregateUlid} has version ${actualVersion} in the event store, not ${expectedVersion}. `
                + `${stored}Load the aggregate again.`,
        );

        this.name = 'ConcurrencyError';
        this.aggregateType = aggregateType;
        this.aggregateUlid = aggregateUlid;
        this.expectedVersion = expectedVersion;
        this.actualVersion = actualVersion;
        hide(this, 'storedEvents', storedEvents);
    }
}

/**
 * A consumer threw an error. The events are stored.
 */
export class ConsumerError extends DurableEventsError {
    constructor({ consumer, event = null, events = event ? [event] : [], cause, failures = [], undelivered = [], aggregateUlid, resumeAfter, sequence }) {
        super(
            'CONSUMER_FAILED',
            (event
                ? `durable-events: consumer ${consumer} failed for event ${event.meta.eventUlid} (${event.meta.type}). The events are stored.`
                : `durable-events: consumer ${consumer} failed to forget ${aggregateUlid}.`)
                + ` Cause: ${causeText(cause)}`,
            { cause },
        );

        this.name = 'ConsumerError';
        this.consumer = consumer;
        this.aggregateUlid = event?.meta.aggregateUlid ?? aggregateUlid;
        this.undelivered = undelivered;

        if (resumeAfter !== undefined) {
            this.resumeAfter = resumeAfter;
        }

        if (sequence !== undefined) {
            this.sequence = sequence;
        }

        // The events have the payloads, for example personal data. Error loggers copy the enumerable
        // properties of an error, thus these properties are not enumerable.
        hide(this, 'event', event);
        hide(this, 'events', events);
        hide(this, 'failures', failures.map((failure) => hide({ consumer: failure.consumer, cause: failure.cause }, 'event', failure.event ?? null)));
    }

    /**
     * The data for a log, without payloads.
     */
    toJSON() {
        return {
            name: this.name,
            code: this.code,
            message: this.message,
            consumer: this.consumer,
            aggregateUlid: this.aggregateUlid,
            event: this.event ? metaOf(this.event) : null,
            cause: describe(this.cause),
            failures: this.failures.map((failure) => ({
                consumer: failure.consumer,
                event: failure.event ? metaOf(failure.event) : null,
                cause: describe(failure.cause),
            })),
            undelivered: this.undelivered,
            ...(this.resumeAfter === undefined ? {} : { resumeAfter: this.resumeAfter }),
            ...(this.sequence === undefined ? {} : { sequence: this.sequence }),
        };
    }
}

/**
 * The metadata of an event that a log can keep: no payload and no custom metadata.
 */
export function metaOf(event) {
    const { eventUlid, type, aggregateType, aggregateUlid, store, version } = event.meta;

    return { eventUlid, type, aggregateType, aggregateUlid, store, version };
}

/**
 * Returns a value as text for an error message. Unlike a template string, it does not throw for a symbol
 * or for an object without a prototype.
 */
export function textOf(value) {
    try {
        return String(value);
    } catch {
        return `a value of the type ${typeof value}`;
    }
}

/**
 * Returns an error with the code USAGE: an error in the code, in the configuration, or in the stored data.
 */
export function usage(message, options) {
    return new DurableEventsError('USAGE', `durable-events: ${message}`, options);
}

/**
 * Returns the error for a ULID that belongs to an aggregate of another class.
 */
export function mismatchError(aggregateUlid, storedType, aggregateType) {
    return new DurableEventsError('AGGREGATE_TYPE_MISMATCH', `durable-events: ${aggregateUlid} belongs to ${storedType}, not to ${aggregateType}.`);
}

// The name and the message of an Error can also be other values than strings.
function causeText(cause) {
    return cause instanceof Error ? `${textOf(cause.name)}: ${textOf(cause.message)}` : textOf(cause);
}

function describe(cause) {
    if (!(cause instanceof Error)) {
        return textOf(cause);
    }

    const text = { name: textOf(cause.name), message: textOf(cause.message) };
    const stack = stackOf(cause);

    return stack === undefined ? text : { ...text, stack };
}

// V8 makes the stack text when the code reads it. For a message that is a symbol, this throws.
function stackOf(cause) {
    try {
        return typeof cause.stack === 'string' ? cause.stack : undefined;
    } catch {
        return undefined;
    }
}

/**
 * Adds a property that loggers do not copy: they copy only the enumerable properties.
 */
export function hide(target, key, value) {
    return Object.defineProperty(target, key, { value, writable: true, configurable: true, enumerable: false });
}
