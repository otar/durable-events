import { env } from 'cloudflare:workers';
import { config } from './config.js';
import { DurableEventsError } from './errors.js';

// The number of tries for one call to the event store, and the wait before the second try.
const ATTEMPTS = 3;
const BASE_DELAY_MS = 50;

/**
 * Calls a method of an event store instance. If the Durable Object resets, for example after a deploy,
 * the call runs again. All methods of the event store are safe to call again.
 */
export async function callStore(locator, method, ...args) {
    for (let attempt = 1; ; attempt++) {
        try {
            // A new stub for each try: Cloudflare advises not to use a stub again after it throws an error.
            return await stub(locator)[method](...args);
        } catch (error) {
            // error.retryable and error.overloaded come from Durable Objects. error.durableObjectReset comes from workerd.
            // An overloaded instance must not get more calls.
            if (attempt >= ATTEMPTS || !(error?.retryable || error?.durableObjectReset) || error?.overloaded) {
                throw error;
            }

            // Exponential backoff with jitter.
            await scheduler.wait(BASE_DELAY_MS * 2 ** (attempt - 1) * (0.5 + Math.random() / 2));
        }
    }
}

/**
 * Returns the Durable Object stub of an event store instance.
 */
function stub({ binding, name }) {
    let namespace = env[binding];

    if (!namespace) {
        throw new DurableEventsError(
            'USAGE',
            `durable-events: there is no Durable Object binding ${binding}. Add it to the Wrangler configuration.`,
        );
    }

    if (config.jurisdiction !== undefined) {
        namespace = namespace.jurisdiction(config.jurisdiction);
    }

    if (config.locationHint !== undefined) {
        // A hint applies only when the instance is made, at its first call.
        return namespace.get(namespace.idFromName(name), { locationHint: config.locationHint });
    }

    return namespace.getByName(name);
}
