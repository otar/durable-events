import { runInDurableObject } from 'cloudflare:test';
import { env } from 'cloudflare:workers';
import { expect } from 'vitest';
import { DurableEventsError, ulid } from '../src/index.js';

/**
 * A binding in front of EVENT_STORE that injects errors into one method. Like a real stub,
 * a stub that threw an error stays broken: each later call on it fails.
 * afterStore: the call runs on the event store first, and then the error comes (a lost response).
 */
export function faultyBinding({ method, error, failures = 1, afterStore = false }) {
    const calls = {};
    let injected = 0;

    const binding = {
        getByName(name) {
            const stub = env.EVENT_STORE.getByName(name);
            let broken = false;

            return new Proxy({}, {
                get(target, property) {
                    // The stub is not a promise.
                    if (property === 'then') {
                        return undefined;
                    }

                    return async (...args) => {
                        if (broken) {
                            throw new Error('This stub is broken after an earlier error.');
                        }

                        calls[property] = (calls[property] ?? 0) + 1;
                        const inject = property === method && injected < failures;

                        if (inject && !afterStore) {
                            injected++;
                            broken = true;
                            throw error;
                        }

                        const result = await stub[property](...args);

                        if (inject) {
                            injected++;
                            broken = true;
                            throw error;
                        }

                        return result;
                    };
                },
            });
        },
    };

    return { binding, calls };
}

/**
 * A row as append() gets it, for a direct call to the event store.
 */
export function storedEvent(version, type, payload, schemaVersion = 1) {
    return { eventUlid: ulid(), version, type, schemaVersion, payload: JSON.stringify(payload), metadata: null, createdAt: new Date().toISOString() };
}

/**
 * Makes all delivery leases of an event store instance expired, as one minute later.
 */
export async function expireLeases(storeName) {
    await runInDurableObject(env.EVENT_STORE.getByName(storeName), (instance, state) => {
        state.storage.sql.exec('UPDATE deliveries SET lease_until = 0');
    });
}

/**
 * Returns the rows of the deliveries table of an event store instance.
 */
export async function deliveryRows(storeName) {
    return runInDurableObject(env.EVENT_STORE.getByName(storeName), (instance, state) =>
        state.storage.sql.exec('SELECT * FROM deliveries').toArray());
}

/**
 * Returns the rows of the table behind of an event store instance.
 */
export async function behindRows(storeName) {
    return runInDurableObject(env.EVENT_STORE.getByName(storeName), (instance, state) =>
        state.storage.sql.exec('SELECT * FROM behind ORDER BY aggregate_ulid, consumer').toArray());
}

/**
 * Makes the retry time of each consumer that is behind past, as after the wait.
 */
export async function expireRetries(storeName) {
    await runInDurableObject(env.EVENT_STORE.getByName(storeName), (instance, state) => {
        state.storage.sql.exec('UPDATE behind SET retry_at = 0');
    });
}

/**
 * Runs a sync or async function and returns its error. Each library error is a DurableEventsError with a code.
 */
export async function caught(run, code) {
    let error;

    try {
        await run();
    } catch (caughtError) {
        error = caughtError;
    }

    expect(error).toBeInstanceOf(DurableEventsError);
    expect(error.code).toBe(code);

    return error;
}

/**
 * Returns what a consumer got, as 'Consumer Type@version'.
 */
export function entry(consumer, event) {
    return `${consumer.constructor.name} ${event.meta.type}@${event.meta.version}`;
}

/**
 * Returns a native promise for an RPC call. Without it, a rejected RPC call is also an unhandled rejection.
 */
export async function settle(call) {
    return await call();
}
