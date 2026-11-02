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
 * Makes an event object again from a stored row, without its constructor.
 */
export function rebuild(eventClass, row, aggregateUlid) {
    // defineProperties, not Object.assign: a "__proto__" key stays a plain property.
    const properties = Object.getOwnPropertyDescriptors(JSON.parse(row.payload));
    const event = Object.defineProperties(Object.create(eventClass.prototype), properties);

    return seal(event, {
        eventUlid: row.event_ulid,
        type: row.type,
        aggregateType: row.aggregate_type,
        aggregateUlid,
        version: row.version,
        createdAt: row.created_at,
    });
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
