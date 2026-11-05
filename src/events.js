import { DurableEventsError } from './errors.js';

// Cloudflare allows 2 MB for one SQLite row. Local workerd does not apply this
// limit, thus the library checks it. The rest of the row needs some room.
// (The runtime itself stops an RPC call of more than 32 MiB, before the call.)
export const MAX_PAYLOAD_BYTES = 1_900_000;

// Names that the library uses on an event. A payload must not have them.
const RESERVED_KEYS = ['meta', 'constructor'];

// meta.custom of an event without metadata.
export const NO_METADATA = Object.freeze({});

const encoder = new TextEncoder();

// The events that makeEvent() made: the events that the aggregates and the consumers get.
const madeEvents = new WeakSet();

/**
 * Returns the payload of an event: a copy of its own enumerable properties, and the copy as JSON.
 * The copy is equal to JSON.parse() of the JSON. Thus the aggregate and the consumers get
 * the same values that load() gets later. With recorded, the event can have the meta of the library.
 */
export function payloadOf(event, name, recorded = false) {
    const ownMeta = (key) => recorded && key === 'meta';
    const reserved = RESERVED_KEYS.find((key) => Object.hasOwn(event, key) && !ownMeta(key));

    if (reserved === 'meta') {
        throw usage(`${name} has a "meta" property. The name "meta" is reserved, and you can record an event only one time.`);
    }

    if (reserved !== undefined) {
        throw usage(`${name} has a "${reserved}" property. The library uses this name.`);
    }

    if (Object.getOwnPropertySymbols(event).length > 0) {
        throw usage(`${name} has a property with a symbol key. The event store keeps only properties with string keys.`);
    }

    const hidden = Object.getOwnPropertyNames(event).find((key) => !ownMeta(key) && !Object.prototype.propertyIsEnumerable.call(event, key));

    if (hidden !== undefined) {
        throw usage(`${name}.${hidden} is not enumerable. The event store keeps only enumerable properties.`);
    }

    const payload = withDepthCheck(name, () => copyObject(event, name));

    return { payload, json: JSON.stringify(payload) };
}

/**
 * Adds the keys of a metadata object to the current metadata. Returns the frozen result for meta.custom,
 * and its JSON for the event store. The JSON is null if there are no keys.
 */
export function addMetadata(current, metadata, path) {
    const prototype = metadata !== null && typeof metadata === 'object' ? Object.getPrototypeOf(metadata) : undefined;

    if (prototype !== Object.prototype && prototype !== null) {
        throw usage(`${path} must be a plain object with JSON values.`);
    }

    if (Object.getOwnPropertySymbols(metadata).length > 0) {
        throw usage(`${path} has a property with a symbol key. The event store keeps only properties with string keys.`);
    }

    const hidden = Object.getOwnPropertyNames(metadata).find((key) => !Object.prototype.propertyIsEnumerable.call(metadata, key));

    if (hidden !== undefined) {
        throw usage(`${path}.${hidden} is not enumerable. The event store keeps only enumerable properties.`);
    }

    const custom = deepFreeze({ ...current, ...withDepthCheck(path, () => copyObject(metadata, path)) });

    return { custom, json: Object.keys(custom).length > 0 ? JSON.stringify(custom) : null };
}

/**
 * Throws an error if the JSON of a payload and its metadata is too large for one row of the event store.
 */
export function checkPayloadSize(name, json, metadataJson = null) {
    const bytes = encoder.encode(json).length + (metadataJson === null ? 0 : encoder.encode(metadataJson).length);

    if (bytes > MAX_PAYLOAD_BYTES) {
        throw new DurableEventsError(
            'PAYLOAD_TOO_LARGE',
            `durable-events: the payload ${metadataJson === null ? `of ${name} has` : `and the metadata of ${name} have`} ${bytes} bytes. The maximum is ${MAX_PAYLOAD_BYTES}.`,
        );
    }
}

/**
 * Makes an event with a prototype and a payload, adds the read-only metadata, and freezes the event and its payload.
 */
export function makeEvent(prototype, payload, meta) {
    const event = Object.create(prototype);

    // defineProperty, not an assignment: a "__proto__" key stays a plain property,
    // and a setter of the class does not run.
    for (const key of Object.keys(payload)) {
        Object.defineProperty(event, key, { value: payload[key], writable: true, enumerable: true, configurable: true });
    }

    // Not enumerable, thus not a part of the payload. deepFreeze() also freezes meta.custom.
    Object.defineProperty(event, 'meta', { value: deepFreeze(meta) });
    madeEvents.add(event);

    return deepFreeze(event);
}

/**
 * Returns true for an event that the library made, for example an item of unsavedEvents.
 */
export function isMadeEvent(event) {
    return madeEvents.has(event);
}

/**
 * Returns a static array of the class itself, not of a parent class: upcasters or formerNames.
 */
export function ownList(someClass, name) {
    return Object.hasOwn(someClass, name) ? someClass[name] : [];
}

/**
 * Returns the schema version of new events of a class: 1, plus 1 for each upcaster.
 */
export function schemaVersion(eventClass) {
    return ownList(eventClass, 'upcasters').length + 1;
}

/**
 * Makes an event object again from a stored row, without its constructor.
 * The type is the current class name, also for a row with a former name.
 * store is the name of the event store instance of the row.
 */
export function rebuild(eventClass, row, aggregateType, aggregateUlid, store) {
    const payload = upcast(eventClass, row, JSON.parse(row.payload));
    const reserved = RESERVED_KEYS.find((key) => Object.hasOwn(payload, key));

    if (reserved !== undefined) {
        throw usage(`the payload of event ${row.event_ulid} (${eventClass.name}) has a "${reserved}" property. The library uses this name.`);
    }

    return makeEvent(eventClass.prototype, payload, {
        eventUlid: row.event_ulid,
        type: eventClass.name,
        aggregateType,
        aggregateUlid,
        store,
        version: row.version,
        createdAt: row.created_at,
        custom: storedMetadata(row),
    });
}

// A row without metadata has null: an event without metadata, or an event that is older than the metadata column.
function storedMetadata(row) {
    if (row.metadata === null || row.metadata === undefined) {
        return NO_METADATA;
    }

    const custom = JSON.parse(row.metadata);

    if (custom === null || typeof custom !== 'object' || Array.isArray(custom)) {
        throw usage(`the metadata of event ${row.event_ulid} is not a JSON object.`);
    }

    return custom;
}

/**
 * Runs the upcasters that the stored payload does not have yet, in order.
 */
function upcast(eventClass, row, payload) {
    const upcasters = ownList(eventClass, 'upcasters');
    const stored = row.schema_version;
    const current = upcasters.length + 1;

    if (!Number.isInteger(stored) || stored < 1) {
        throw usage(`event ${row.event_ulid} has schema version ${stored}. A schema version is an integer of 1 or more.`);
    }

    if (stored > current) {
        throw new DurableEventsError(
            'UNKNOWN_EVENT',
            `durable-events: event ${row.event_ulid} has schema version ${stored}, but ${eventClass.name} has version ${current}. `
                + 'Code that is older than the event cannot load it. Do not remove upcasters.',
        );
    }

    for (let version = stored; version < current; version++) {
        const step = `the upcaster from version ${version} to ${version + 1} of ${eventClass.name}`;

        try {
            payload = upcasters[version - 1](payload);
        } catch (cause) {
            throw usage(`${step} failed for event ${row.event_ulid}.`, { cause });
        }

        if (typeof payload?.then === 'function') {
            // The promise is not used. Without a handler, its rejection would be unhandled.
            Promise.resolve(payload).catch(() => {});
            throw usage(`${step} returned a promise for event ${row.event_ulid}. An upcaster must be sync.`);
        }

        const prototype = payload !== null && typeof payload === 'object' ? Object.getPrototypeOf(payload) : undefined;

        if (prototype !== Object.prototype && prototype !== null) {
            throw usage(`${step} must return a plain object (event ${row.event_ulid}).`);
        }
    }

    if (stored < current) {
        // A copy: an upcaster can return an object that other code also uses, and the event gets frozen.
        const path = `${eventClass.name} (event ${row.event_ulid}, after its upcasters)`;
        payload = withDepthCheck(path, () => copyObject(payload, path));
    }

    return payload;
}

/**
 * Copies the own enumerable properties of an object, and checks that each value is a JSON value.
 */
function copyObject(value, path) {
    const copy = {};

    for (const key of Object.keys(value)) {
        const item = copyJson(value[key], `${path}.${key}`);

        if (key === '__proto__') {
            Object.defineProperty(copy, key, { value: item, writable: true, enumerable: true, configurable: true });
        } else {
            copy[key] = item;
        }
    }

    return copy;
}

function copyJson(value, path) {
    if (value === null || typeof value === 'string' || typeof value === 'boolean') {
        return value;
    }

    if (typeof value === 'number' && Number.isFinite(value)) {
        // JSON has no -0: JSON.stringify(-0) is "0".
        return value === 0 ? 0 : value;
    }

    if (Array.isArray(value)) {
        const copy = new Array(value.length);

        // A hole of a sparse array is undefined, thus it is not a JSON value.
        for (let index = 0; index < value.length; index++) {
            copy[index] = copyJson(value[index], `${path}[${index}]`);
        }

        return copy;
    }

    const prototype = typeof value === 'object' ? Object.getPrototypeOf(value) : undefined;

    if (prototype === Object.prototype || prototype === null) {
        return copyObject(value, path);
    }

    throw usage(`${path} is not a JSON value. Use only strings, finite numbers, booleans, null, arrays, and plain objects.`);
}

// A circular value or a very deep value makes the stack overflow.
function withDepthCheck(path, copy) {
    try {
        return copy();
    } catch (error) {
        if (error instanceof RangeError) {
            throw usage(`${path} is circular or nested too deeply. A payload must be a tree of JSON values.`, { cause: error });
        }

        throw error;
    }
}

// A loop, not a recursion: a deep payload that the copy accepted must not overflow the stack here.
function deepFreeze(root) {
    const values = [root];

    while (values.length > 0) {
        const value = values.pop();

        if (value !== null && typeof value === 'object') {
            // A loop, not push(...items): a large array has too many items for the arguments of one call.
            for (const item of Object.values(Object.freeze(value))) {
                values.push(item);
            }
        }
    }

    return root;
}

function usage(message, options) {
    return new DurableEventsError('USAGE', `durable-events: ${message}`, options);
}
