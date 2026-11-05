import { eventName } from './config.js';
import { DurableEventsError, textOf } from './errors.js';
import { NO_METADATA, addMetadata, checkPayloadSize, makeEvent, payloadOf } from './events.js';
import { isUlid, ulid } from './ulid.js';

// The meta values that a test can give. The type always comes from the class of the event.
const KEYS = ['eventUlid', 'aggregateType', 'aggregateUlid', 'store', 'version', 'createdAt', 'custom'];

/**
 * For tests: returns the frozen copy of an event with meta, the same as a consumer gets it.
 * Each meta value that the test does not give gets a default. Production code records events with recordThat().
 */
export function testEvent(event, meta = {}) {
    if (event === null || typeof event !== 'object') {
        throw usage('testEvent() needs an event object.');
    }

    if (meta === null || typeof meta !== 'object' || Array.isArray(meta)) {
        throw usage('testEvent() needs an object with the meta values as its second argument.');
    }

    const unknown = Object.keys(meta).find((key) => !KEYS.includes(key));

    if (unknown !== undefined) {
        throw usage(`testEvent() has no meta value "${unknown}". The values are ${KEYS.join(', ')}.`);
    }

    const type = eventName(event, 'testEvent');
    const { payload, json } = payloadOf(event, type);
    // A value of undefined gets the default. Each other value must be valid, also null.
    const given = (key, fallback) => (meta[key] === undefined ? fallback() : meta[key]);
    const { custom, json: metadataJson } = addMetadata(NO_METADATA, given('custom', () => ({})), 'custom');
    checkPayloadSize(type, json, metadataJson);

    const values = {
        eventUlid: given('eventUlid', ulid),
        type,
        aggregateType: given('aggregateType', () => 'TestAggregateRoot'),
        aggregateUlid: given('aggregateUlid', ulid),
        store: given('store', () => 'global'),
        version: given('version', () => 1),
        createdAt: given('createdAt', () => new Date().toISOString()),
        custom,
    };

    for (const key of ['eventUlid', 'aggregateUlid']) {
        if (!isUlid(values[key])) {
            throw usage(`testEvent() needs "${key}" as a valid ULID, not ${textOf(values[key])}.`);
        }
    }

    for (const key of ['aggregateType', 'store']) {
        if (typeof values[key] !== 'string' || values[key] === '') {
            throw usage(`testEvent() needs "${key}" as a string that is not empty.`);
        }
    }

    if (!Number.isSafeInteger(values.version) || values.version < 1) {
        throw usage(`testEvent() needs "version" as an integer of 1 or more, not ${textOf(values.version)}.`);
    }

    // Only the form of recordThat(), for example '2026-01-01T00:00:00.000Z'. Date.parse() also accepts
    // other forms, and it changes a day that does not exist, for example February 30, to another day.
    if (typeof values.createdAt !== 'string' || Number.isNaN(Date.parse(values.createdAt)) || new Date(values.createdAt).toISOString() !== values.createdAt) {
        throw usage(`testEvent() needs "createdAt" in the form of toISOString(), for example '2026-01-01T00:00:00.000Z', not ${textOf(values.createdAt)}.`);
    }

    return makeEvent(Object.getPrototypeOf(event), payload, values);
}

function usage(message) {
    return new DurableEventsError('USAGE', `durable-events: ${message}`);
}
