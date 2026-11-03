import { env } from 'cloudflare:workers';
import { EventConsumer } from './event-consumer.js';
import { ownList } from './events.js';

export const config = {
    binding: 'EVENT_STORE',
    events: null, // Map of event name to class (a Vite glob object)
    loadEvent: null, // Function that returns the module of an event (a template string import)
    consumers: [],
};

const loadedEvents = new Map();

const GLOB_HINT = " For a Vite glob, use import.meta.glob('./folder/*.js', { eager: true, import: 'default' }).";

/**
 * Gives the event classes and the consumers to the library.
 */
export function configure({ events, consumers = [], binding = 'EVENT_STORE' } = {}) {
    // A minifier that changes class names also changes this name. The class
    // names are the event names in the event store, thus stop now.
    if (EventConsumer.name !== 'EventConsumer') {
        throw new Error(
            'durable-events: the build tool changed the class names. The library needs the real class names, '
                + 'because they are the event names in the event store. In wrangler, do not set "keep_names": false. '
                + 'In Vite, set build.rolldownOptions.output.keepNames: true.',
        );
    }

    if (typeof events !== 'function' && (events === null || typeof events !== 'object')) {
        throw new Error('durable-events: configure() needs the "events" option.');
    }

    const eventClasses = typeof events === 'function' ? null : eventMap(events);

    // The keys are the file paths of a Vite glob, or the positions in an array. The error names them.
    const keys = Array.isArray(consumers) ? [...consumers.keys()] : Object.keys(consumers).sort();
    const consumerClasses = keys.map((key) => consumers[key]);

    for (const [index, Consumer] of consumerClasses.entries()) {
        if (!(Consumer?.prototype instanceof EventConsumer)) {
            throw new Error(
                `durable-events: ${Consumer?.name ?? `the consumer ${keys[index]}`} must be a class that extends EventConsumer.${GLOB_HINT}`,
            );
        }
    }

    // All checks passed. Now change the configuration.
    config.events = eventClasses;
    config.loadEvent = eventClasses ? null : events;
    config.consumers = consumerClasses.map((Consumer) => new Consumer());
    config.binding = binding;
    loadedEvents.clear();
}

/**
 * Returns the stored name of an event, and checks its class, if possible without I/O.
 */
export function eventName(event) {
    const name = event.constructor.name;

    if (config.events && config.events.get(name) !== event.constructor) {
        throw new Error(`durable-events: ${name} is not an event class from the events folder.`);
    }

    if (!config.events && !config.loadEvent) {
        throw new Error('durable-events: call configure() before you use an aggregate.');
    }

    return name;
}

/**
 * Returns the event class for a stored event name.
 */
export async function eventClass(name) {
    if (config.events) {
        if (!config.events.has(name)) {
            throw new Error(`durable-events: there is no event class ${name} in the events folder.`);
        }

        return config.events.get(name);
    }

    if (!config.loadEvent) {
        throw new Error('durable-events: call configure() before you use an aggregate.');
    }

    if (!loadedEvents.has(name)) {
        let module;

        try {
            module = await config.loadEvent(name);
        } catch (cause) {
            throw new Error(`durable-events: there is no event class ${name} in the events folder.`, { cause });
        }

        checkEventClass(module?.default, name, name);
        loadedEvents.set(name, module.default);
    }

    return loadedEvents.get(name);
}

/**
 * Returns the name of the event store instance, if the code does not give one with store().
 */
export function defaultStoreName(aggregateClass, aggregateUlid) {
    switch (aggregateClass.defaultStore) {
        case 'global':
            return 'global';
        case 'per-aggregate':
            return aggregateUlid;
        default:
            throw new Error(`durable-events: ${aggregateClass.name}.defaultStore must be 'global' or 'per-aggregate'.`);
    }
}

/**
 * Returns the Durable Object stub of an event store instance.
 */
export function eventStore(aggregateClass, name) {
    const bindingName = aggregateClass.binding ?? config.binding;
    const namespace = env[bindingName];

    if (!namespace) {
        throw new Error(`durable-events: there is no Durable Object binding ${bindingName}. Add it to the Wrangler configuration.`);
    }

    return namespace.getByName(name);
}

/**
 * Makes the map from each stored event name to its class, from a Vite glob object.
 */
function eventMap(events) {
    const map = new Map();

    for (const [path, eventClass] of Object.entries(events)) {
        const name = path.split('/').pop().replace(/\.[^.]+$/, '');
        checkEventClass(eventClass, name, path, GLOB_HINT);
        map.set(name, eventClass);
    }

    // A stored event with a former name loads as the renamed class.
    for (const eventClass of [...map.values()]) {
        for (const formerName of ownList(eventClass, 'formerNames')) {
            if (map.has(formerName)) {
                throw new Error(`durable-events: ${eventClass.name}.formerNames has ${formerName}, but another event uses this name.`);
            }

            map.set(formerName, eventClass);
        }
    }

    return map;
}

function checkEventClass(eventClass, name, file, hint = '') {
    if (typeof eventClass !== 'function' || eventClass.name !== name) {
        throw new Error(`durable-events: the file of ${file} must have one class, named ${name}, as its default export.${hint}`);
    }

    const upcasters = ownList(eventClass, 'upcasters');

    if (!Array.isArray(upcasters) || !upcasters.every((upcaster) => typeof upcaster === 'function')) {
        throw new Error(`durable-events: ${name}.upcasters must be an array of functions.`);
    }

    checkFormerNames(eventClass);
}

/**
 * Checks the static formerNames of an event class or an aggregate class, and returns them.
 */
export function checkFormerNames(someClass) {
    const formerNames = ownList(someClass, 'formerNames');

    if (!Array.isArray(formerNames) || !formerNames.every((formerName) => typeof formerName === 'string' && formerName !== '')) {
        throw new Error(`durable-events: ${someClass.name}.formerNames must be an array of class names.`);
    }

    return formerNames;
}
