/**
 * Returns the payload of an event: a copy of its own enumerable properties.
 * Throws an error if a value is not a JSON value.
 */
export function payloadOf(event) {
    if (Object.hasOwn(event, 'meta')) {
        throw new Error(
            `durable-events: ${event.constructor.name} has a "meta" property. `
                + 'The name "meta" is reserved, and you can record an event only one time.',
        );
    }

    if (!Object.isExtensible(event)) {
        throw new Error(`durable-events: ${event.constructor.name} is not extensible. Do not freeze or seal events: the library freezes them.`);
    }

    const readOnly = Object.keys(event).find((key) => !Object.getOwnPropertyDescriptor(event, key).configurable);

    if (readOnly !== undefined) {
        throw new Error(`durable-events: ${event.constructor.name}.${readOnly} is read-only. Use normal properties: the library freezes events.`);
    }

    const payload = { ...event };
    checkJson(payload, event.constructor.name);

    return payload;
}

/**
 * Adds the read-only metadata to an event, and freezes the event and its payload.
 */
export function seal(event, meta) {
    // Not enumerable, thus not a part of the payload.
    Object.defineProperty(event, 'meta', { value: Object.freeze(meta) });

    return deepFreeze(event);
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
 * The type and the aggregate type are the current class names, also for a row with a former name.
 */
export function rebuild(eventClass, row, aggregateType, aggregateUlid) {
    const payload = upcast(eventClass, row, JSON.parse(row.payload));

    // defineProperties, not Object.assign: a "__proto__" key stays a plain property.
    const event = Object.defineProperties(Object.create(eventClass.prototype), Object.getOwnPropertyDescriptors(payload));

    return seal(event, {
        eventUlid: row.event_ulid,
        type: eventClass.name,
        aggregateType,
        aggregateUlid,
        version: row.version,
        createdAt: row.created_at,
    });
}

/**
 * Runs the upcasters that the stored payload does not have yet, in order.
 */
function upcast(eventClass, row, payload) {
    const upcasters = ownList(eventClass, 'upcasters');

    if (row.schema_version > upcasters.length + 1) {
        throw new Error(
            `durable-events: event ${row.event_ulid} has schema version ${row.schema_version}, `
                + `but ${eventClass.name} has version ${upcasters.length + 1}. Do not remove upcasters.`,
        );
    }

    const steps = upcasters.slice(row.schema_version - 1);

    for (const upcaster of steps) {
        try {
            payload = upcaster(payload);
        } catch (cause) {
            throw new Error(`durable-events: an upcaster of ${eventClass.name} failed for event ${row.event_ulid}.`, { cause });
        }

        const prototype = payload !== null && typeof payload === 'object' ? Object.getPrototypeOf(payload) : undefined;

        if (prototype !== Object.prototype && prototype !== null) {
            throw new Error(`durable-events: each upcaster of ${eventClass.name} must return a plain object.`);
        }
    }

    if (steps.length > 0) {
        checkJson(payload, `${eventClass.name} (after its upcasters)`);

        // A copy: an upcaster can return an object that other code also uses, and the event gets frozen.
        payload = JSON.parse(JSON.stringify(payload));
    }

    return payload;
}

function checkJson(value, path) {
    if (value === null || typeof value === 'string' || typeof value === 'boolean') {
        return;
    }

    if (typeof value === 'number' && Number.isFinite(value)) {
        return;
    }

    if (Array.isArray(value)) {
        // entries() also gives the holes of a sparse array, as undefined.
        for (const [index, item] of value.entries()) {
            checkJson(item, `${path}[${index}]`);
        }

        return;
    }

    const prototype = typeof value === 'object' ? Object.getPrototypeOf(value) : undefined;

    if (prototype === Object.prototype || prototype === null) {
        Object.entries(value).forEach(([key, item]) => checkJson(item, `${path}.${key}`));
        return;
    }

    throw new Error(
        `durable-events: ${path} is not a JSON value. Use only strings, finite numbers, booleans, null, arrays, and plain objects.`,
    );
}

function deepFreeze(value) {
    if (value !== null && typeof value === 'object') {
        Object.values(Object.freeze(value)).forEach(deepFreeze);
    }

    return value;
}
