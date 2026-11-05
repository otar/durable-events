import { EventConsumer } from './event-consumer.js';
import { DurableEventsError } from './errors.js';
import { ownList } from './events.js';

export const config = {
    binding: 'EVENT_STORE',
    events: null, // Map of event name to class (a Vite glob object)
    loadEvent: null, // Function that returns the module of an event (a template string import)
    consumers: [],
    locationHint: undefined,
    jurisdiction: undefined,
    store: 'global', // The default event store instance
};

const OPTIONS = ['events', 'consumers', 'binding', 'store', 'locationHint', 'jurisdiction'];

const loadedEvents = new Map();

const GLOB_HINT = " For a Vite glob, use import.meta.glob('./folder/*.js', { eager: true, import: 'default' }).";

/**
 * Gives the event classes, the consumers, and the event store options to the library.
 * A second call replaces all options of the first call.
 */
export function setupDurableEvents(options = {}) {
    if (options === null || typeof options !== 'object') {
        throw usage('setupDurableEvents() needs an object with the options.');
    }

    // A typo in an option name must not turn off a part of the library without an error.
    const unknown = Object.keys(options).find((key) => !OPTIONS.includes(key));

    if (unknown !== undefined) {
        throw usage(`setupDurableEvents() has no option "${unknown}". The options are ${OPTIONS.join(', ')}.`);
    }

    const { events, consumers = [], binding = 'EVENT_STORE', store = 'global', locationHint, jurisdiction } = options;

    // A minifier that changes class names also changes this name. The class
    // names are the event names in the event store, thus stop now.
    if (EventConsumer.name !== 'EventConsumer') {
        throw usage(
            'the build tool changed the class names. The library needs the real class names, '
                + 'because they are the event names in the event store. In wrangler, do not set "keep_names": false. '
                + 'In Vite, set build.rolldownOptions.output.keepNames: true.',
        );
    }

    if (typeof events !== 'function' && (events === null || typeof events !== 'object')) {
        throw usage('setupDurableEvents() needs the "events" option.');
    }

    if (Array.isArray(events)) {
        throw usage('"events" must be a Vite glob object or a function that imports an event file, not an array.');
    }

    if (typeof binding !== 'string' || binding === '') {
        throw usage(
            typeof binding?.getByName === 'function'
                ? '"binding" is the name of the Durable Object binding, for example \'EVENT_STORE\', not the binding object.'
                : '"binding" must be the name of a Durable Object binding.',
        );
    }

    if (typeof store !== 'string' || store === '') {
        throw usage('"store" must be the name of an event store instance, for example \'global\'.');
    }

    for (const [name, value, example] of [['locationHint', locationHint, 'weur'], ['jurisdiction', jurisdiction, 'eu']]) {
        if (value !== undefined && (typeof value !== 'string' || value === '')) {
            throw usage(`"${name}" must be a string, for example '${example}'.`);
        }
    }

    const eventClasses = typeof events === 'function' ? null : eventMap(events);

    if (consumers === null || typeof consumers !== 'object') {
        throw usage('"consumers" must be an array of classes or a Vite glob object.');
    }

    // The keys are the file paths of a Vite glob, or the positions in an array. The error names them.
    const keys = Array.isArray(consumers) ? [...consumers.keys()] : Object.keys(consumers).sort();
    const consumerClasses = keys.map((key) => consumers[key]);

    const names = new Map();

    for (const [index, Consumer] of consumerClasses.entries()) {
        if (!(Consumer?.prototype instanceof EventConsumer)) {
            throw usage(`${Consumer?.name ?? `the consumer ${keys[index]}`} must be a class that extends EventConsumer.${GLOB_HINT}`);
        }

        // The event store keeps the position of a consumer that is behind by the class name.
        if (Consumer.name === '' || Consumer.name === 'default') {
            throw usage(`the consumer ${keys[index]} needs a class name, for example export default class UserProjection extends EventConsumer.`);
        }

        if (names.has(Consumer.name)) {
            throw usage(`the consumers ${names.get(Consumer.name)} and ${keys[index]} have the same class name ${Consumer.name}. Each consumer needs its own name.`);
        }

        if (Consumer.independent !== undefined) {
            throw usage(`${Consumer.name} has static independent, but the library does not have this field any more. `
                + 'Remove it: if a consumer fails, the other consumers continue, and the failed consumer catches up later.');
        }

        names.set(Consumer.name, keys[index]);
    }

    // All checks passed. Now change the configuration.
    config.events = eventClasses;
    config.loadEvent = eventClasses ? null : events;
    config.consumers = consumerClasses.map((Consumer) => new Consumer());
    config.binding = binding;
    config.store = store;
    config.locationHint = locationHint;
    config.jurisdiction = jurisdiction;
    loadedEvents.clear();
}

/**
 * Returns the stored name of an event, and checks its class, if possible without I/O.
 * method is the name of the function that the error message names.
 */
export function eventName(event, method = 'recordThat') {
    // The class from the prototype: an own "constructor" property cannot hide it.
    const EventClass = Object.getPrototypeOf(event)?.constructor;

    // For example an object with a null prototype.
    if (typeof EventClass !== 'function') {
        throw usage(`${method}() needs an object of an event class.`);
    }

    const name = EventClass.name;

    if (config.events && config.events.get(name) !== EventClass) {
        throw usage(`${name} is not an event class from the events folder.`);
    }

    // For example Object.create(otherEvent): the payload values come through the prototype, and the event store
    // would keep only the own properties. Thus load() would give another state.
    if (Object.getPrototypeOf(event) !== EventClass.prototype) {
        throw usage(`this ${name} object has another object as its prototype, not ${name}.prototype. Make each event with new and its event class.`);
    }

    if (!config.events && !config.loadEvent) {
        throw usage('call setupDurableEvents() before you use an aggregate.');
    }

    return name;
}

/**
 * Returns the event class for a stored event name.
 */
export async function eventClass(name) {
    if (config.events) {
        if (!config.events.has(name)) {
            throw new DurableEventsError('UNKNOWN_EVENT', `durable-events: there is no event class ${name} in the events folder.`);
        }

        return config.events.get(name);
    }

    if (!config.loadEvent) {
        throw usage('call setupDurableEvents() before you use an aggregate.');
    }

    if (!loadedEvents.has(name)) {
        let module;

        try {
            module = await config.loadEvent(name);
        } catch (cause) {
            throw new DurableEventsError('UNKNOWN_EVENT', `durable-events: there is no event class ${name} in the events folder.`, { cause });
        }

        // After a rename, a file with the former name can re-export the renamed class:
        // export { default } from './NewName.js';
        const EventClass = module?.default;
        const formerNames = typeof EventClass === 'function' ? ownList(EventClass, 'formerNames') : [];
        const renamed = EventClass?.name !== name && Array.isArray(formerNames) && formerNames.includes(name);

        checkEventClass(EventClass, renamed ? EventClass.name : name, name);
        loadedEvents.set(name, EventClass);
    }

    return loadedEvents.get(name);
}

/**
 * Returns the name of the event store instance, if the code does not give one with store().
 */
export function defaultStoreName(aggregateClass) {
    const { storeName } = aggregateClass;

    if (storeName === undefined) {
        return config.store;
    }

    if (storeName === null) {
        throw usage(`${aggregateClass.name} has storeName = null, thus each call needs store(name). `
            + `For example: ${aggregateClass.name}.store(name).load(ulid).`);
    }

    if (typeof storeName !== 'string' || storeName === '') {
        throw usage(`${aggregateClass.name}.storeName must be a string that is not empty, or null.`);
    }

    return storeName;
}

/**
 * Makes the map from each stored event name to its class, from a Vite glob object.
 */
function eventMap(events) {
    const map = new Map();
    const paths = new Map();

    for (const [path, eventClass] of Object.entries(events)) {
        const name = path.split('/').pop().replace(/\.[^.]+$/, '');

        // For example two files with the same name in two subfolders.
        if (paths.has(name)) {
            throw usage(`${paths.get(name)} and ${path} give the same event name ${name}. Each event name must be unique.`);
        }

        paths.set(name, path);
        checkEventClass(eventClass, name, path, GLOB_HINT);
        map.set(name, eventClass);
    }

    // A stored event with a former name loads as the renamed class.
    for (const eventClass of [...map.values()]) {
        for (const formerName of ownList(eventClass, 'formerNames')) {
            if (formerName === eventClass.name) {
                throw usage(`${eventClass.name}.formerNames has the current name of the class. Give only the earlier names.`);
            }

            if (map.has(formerName)) {
                throw usage(`${eventClass.name}.formerNames has ${formerName}, but another event uses this name.`);
            }

            map.set(formerName, eventClass);
        }
    }

    return map;
}

function checkEventClass(eventClass, name, file, hint = '') {
    // An arrow function has no prototype, thus it is not a class.
    if (typeof eventClass !== 'function' || typeof eventClass.prototype !== 'object' || eventClass.name !== name) {
        throw usage(`the file of ${file} must have one class, named ${name}, as its default export.${hint}`);
    }

    const upcasters = ownList(eventClass, 'upcasters');

    if (!Array.isArray(upcasters) || !upcasters.every((upcaster) => typeof upcaster === 'function')) {
        throw usage(`${name}.upcasters must be an array of functions.`);
    }

    checkFormerNames(eventClass);
}

/**
 * Checks the static formerNames of an event class or an aggregate class, and returns them.
 */
export function checkFormerNames(someClass) {
    const formerNames = ownList(someClass, 'formerNames');

    if (!Array.isArray(formerNames) || !formerNames.every((formerName) => typeof formerName === 'string' && formerName !== '')) {
        throw usage(`${someClass.name}.formerNames must be an array of class names.`);
    }

    return formerNames;
}

function usage(message) {
    return new DurableEventsError('USAGE', `durable-events: ${message}`);
}
