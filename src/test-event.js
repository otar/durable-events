import { eventName } from './config.js';
import { DurableEventsError } from './errors.js';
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

    if (meta === null || typeof meta !== 'object') {
        throw usage('testEvent() needs an object with the meta values as its second argument.');
    }

    const unknown = Object.keys(meta).find((key) => !KEYS.includes(key));

    if (unknown !== undefined) {
        throw usage(`testEvent() has no meta value "${unknown}". The values are ${KEYS.join(', ')}.`);
    }

    const type = eventName(event);
    const { payload, json } = payloadOf(event, type);
    const { custom, json: metadataJson } = addMetadata(NO_METADATA, meta.custom ?? {}, 'custom');
    checkPayloadSize(type, json, metadataJson);

    const values = {
        eventUlid: meta.eventUlid ?? ulid(),
        type,
        aggregateType: meta.aggregateType ?? 'TestAggregateRoot',
        aggregateUlid: meta.aggregateUlid ?? ulid(),
        store: meta.store ?? 'global',
        version: meta.version ?? 1,
        createdAt: meta.createdAt ?? new Date().toISOString(),
        custom,
    };

    for (const key of ['eventUlid', 'aggregateUlid']) {
        if (!isUlid(values[key])) {
            throw usage(`testEvent() needs "${key}" as a valid ULID, not ${values[key]}.`);
        }
    }

    for (const key of ['aggregateType', 'store']) {
        if (typeof values[key] !== 'string' || values[key] === '') {
            throw usage(`testEvent() needs "${key}" as a string that is not empty.`);
        }
    }

    if (!Number.isSafeInteger(values.version) || values.version < 1) {
        throw usage(`testEvent() needs "version" as an integer of 1 or more, not ${values.version}.`);
    }

    if (typeof values.createdAt !== 'string' || Number.isNaN(Date.parse(values.createdAt))) {
        throw usage(`testEvent() needs "createdAt" as an ISO 8601 time, not ${values.createdAt}.`);
    }

    return makeEvent(Object.getPrototypeOf(event), payload, values);
}

function usage(message) {
    return new DurableEventsError('USAGE', `durable-events: ${message}`);
}
