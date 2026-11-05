import { env } from 'cloudflare:workers';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { AggregateRoot, EventConsumer, redeliver, replay, setupDurableEvents, stats, ulid } from '../src/index.js';
import NoteAggregateRoot from './fixtures/aggregates/NoteAggregateRoot.js';
import UserAggregateRoot from './fixtures/aggregates/UserAggregateRoot.js';
import UserCreated from './fixtures/events/UserCreated.js';
import UserMarkedActive from './fixtures/events/UserMarkedActive.js';
import { expireLeases, storedEvent } from './helpers.js';

const fixtureEvents = import.meta.glob('./fixtures/events/*.js', { eager: true, import: 'default' });

beforeEach(() => {
    setupDurableEvents({ events: fixtureEvents });
});

afterEach(() => {
    delete env.FAKE;
});

describe('setupDurableEvents()', () => {
    it('needs the events option', () => {
        expect(() => setupDurableEvents()).toThrow('needs the "events" option');
    });

    it('rejects a class name that is not the file name', () => {
        expect(() => setupDurableEvents({ events: { './events/UserRemoved.js': UserCreated } })).toThrow('named UserRemoved');
    });

    it('rejects a consumer that does not extend EventConsumer', () => {
        class Mailer {}
        expect(() => setupDurableEvents({ events: {}, consumers: [Mailer] })).toThrow('Mailer must be a class that extends EventConsumer');

        // A Vite glob without import: 'default' gives modules, not classes.
        const modules = { './consumers/Mailer.js': { default: Mailer } };
        expect(() => setupDurableEvents({ events: {}, consumers: modules })).toThrow("the consumer ./consumers/Mailer.js must be a class that extends EventConsumer. For a Vite glob, use import.meta.glob('./folder/*.js', { eager: true, import: 'default' })");
        expect(() => setupDurableEvents({ events: {}, consumers: [undefined] })).toThrow('the consumer 0 must be a class that extends EventConsumer');
    });

    it('rejects upcasters that are not an array of functions', () => {
        class TaskAdded {
            static upcasters = 'not an array';
        }

        expect(() => setupDurableEvents({ events: { './events/TaskAdded.js': TaskAdded } })).toThrow('TaskAdded.upcasters must be an array of functions');
    });

    it('rejects a former name that another event uses', () => {
        class TaskAdded {}
        class TaskCreated {
            static formerNames = ['TaskAdded'];
        }

        const events = { './events/TaskAdded.js': TaskAdded, './events/TaskCreated.js': TaskCreated };
        expect(() => setupDurableEvents({ events })).toThrow('TaskCreated.formerNames has TaskAdded, but another event uses this name');
    });

    it('loads the event classes with a function', async () => {
        setupDurableEvents({ events: (name) => import(`./fixtures/events/${name}.js`) });

        const userUlid = ulid();
        await (await UserAggregateRoot.load(userUlid)).create('otar@example.com', 'hash').markActive().save();

        const user = await UserAggregateRoot.load(userUlid);
        expect(user.active).toBe(true);
        expect(user.history[1]).toBeInstanceOf(UserMarkedActive);
    });
});

describe('setupDurableEvents() options', () => {
    it('rejects an unknown option, and keeps the configuration', async () => {
        const received = [];

        class Recorder extends EventConsumer {
            handle(event) {
                received.push(event.meta.type);
            }
        }

        setupDurableEvents({ events: fixtureEvents, consumers: [Recorder] });
        expect(() => setupDurableEvents({ events: fixtureEvents, consumer: [] })).toThrow('has no option "consumer"');

        // The failed call did not replace the consumers.
        await NoteAggregateRoot.start().add('Text').save();
        expect(received).toEqual(['NoteAdded']);
    });

    it('needs the name of the binding, not the binding object', () => {
        expect(() => setupDurableEvents({ events: fixtureEvents, binding: env.EVENT_STORE })).toThrow('not the binding object');
        expect(() => setupDurableEvents({ events: fixtureEvents, binding: '' })).toThrow('"binding" must be the name of a Durable Object binding');
        expect(() => setupDurableEvents({ events: fixtureEvents, binding: 'EVENT_STORE' })).not.toThrow();
    });

    it('rejects an array of events', () => {
        expect(() => setupDurableEvents({ events: [UserCreated] })).toThrow('"events" must be a Vite glob object or a function');
    });

    it('rejects two files with the same name in a glob, and names both paths', () => {
        class First {}
        class Second {}
        Object.defineProperty(First, 'name', { value: 'UserCreated' });
        Object.defineProperty(Second, 'name', { value: 'UserCreated' });

        const events = { './events/a/UserCreated.js': First, './events/b/UserCreated.js': Second };
        expect(() => setupDurableEvents({ events })).toThrow(/\.\/events\/a\/UserCreated\.js and \.\/events\/b\/UserCreated\.js give the same event name UserCreated/);
    });

    it('rejects an arrow function as the default export', () => {
        // The name comes from the variable, but an arrow function is not a class.
        const UserCreated = () => {};
        expect(() => setupDurableEvents({ events: { './events/UserCreated.js': UserCreated } })).toThrow('must have one class, named UserCreated');
    });

    it('rejects formerNames with the current class name', () => {
        class TaskRemoved {
            static formerNames = ['TaskRemoved'];
        }

        expect(() => setupDurableEvents({ events: { './events/TaskRemoved.js': TaskRemoved } })).toThrow('TaskRemoved.formerNames has the current name');
    });
});

describe('Renamed events without a Vite glob', () => {
    class ListAggregateRoot extends AggregateRoot {
        history = [];

        applyEvents(event) {
            this.history.push(event);
        }
    }

    const append = (aggregateUlid, type, payload) =>
        env.EVENT_STORE.getByName('global').append('ListAggregateRoot', aggregateUlid, 0, [storedEvent(1, type, payload)]);

    beforeEach(() => {
        setupDurableEvents({ events: (name) => import(`./fixtures/renamed-events/${name}.js`) });
    });

    it('loads a stored event with a former name as the renamed class', async () => {
        const listUlid = ulid();
        await append(listUlid, 'TaskDeleted', { name: 'One' });

        const { default: TaskRemoved } = await import('./fixtures/renamed-events/TaskRemoved.js');
        const list = await ListAggregateRoot.load(listUlid);
        expect(list.history[0]).toBeInstanceOf(TaskRemoved);
        expect(list.history[0].name).toBe('One');
        expect(list.history[0].meta.type).toBe('TaskRemoved');
    });

    it('rejects a file that re-exports a class without the name in formerNames', async () => {
        const listUlid = ulid();
        await append(listUlid, 'ReportShut', { reason: 'done' });

        const error = await ListAggregateRoot.load(listUlid).catch((caught) => caught);
        expect(error.code).toBe('USAGE');
        expect(error.message).toContain('must have one class, named ReportShut');
    });
});

describe('Order of the consumers', () => {
    it('follows the sorted paths of a glob, not the order of its keys', async () => {
        const order = [];
        // A class with the label as its name: the event store keeps the name of a consumer.
        const make = (label) => ({
            [label]: class extends EventConsumer {
                handle() {
                    order.push(label);
                }
            },
        })[label];

        // Keys in reverse order. Capital letters sort before small letters.
        const consumers = {
            './consumers/b.js': make('b'),
            './consumers/B.js': make('B'),
            './consumers/a.js': make('a'),
            './consumers/A.js': make('A'),
        };

        setupDurableEvents({ events: fixtureEvents, consumers });
        await NoteAggregateRoot.start().add('Text').save();
        expect(order).toEqual(['A', 'B', 'a', 'b']);
    });
});

describe('Event store location', () => {
    // A namespace that records its calls, and forwards them to the real event store.
    function fakeNamespace() {
        const calls = { idFromName: [], get: [], getByName: [] };

        const namespace = {
            idFromName(name) {
                calls.idFromName.push(name);
                return env.EVENT_STORE.idFromName(name);
            },
            get(id, options) {
                calls.get.push(options);
                return env.EVENT_STORE.get(id);
            },
            getByName(name) {
                calls.getByName.push(name);
                return env.EVENT_STORE.getByName(name);
            },
        };

        return { namespace, calls };
    }

    it('gives the locationHint to get() with the id of the name', async () => {
        const { namespace, calls } = fakeNamespace();
        env.FAKE = namespace;
        setupDurableEvents({ events: fixtureEvents, binding: 'FAKE', locationHint: 'weur' });

        const note = NoteAggregateRoot.start();
        await note.add('Text').save();

        expect(calls.idFromName).toContain('global');
        expect(calls.get).toContainEqual({ locationHint: 'weur' });
        expect(calls.getByName).toEqual([]);
        expect((await NoteAggregateRoot.load(note.ulid)).notes).toEqual(['Text']);
    });

    it('calls getByName() without a locationHint', async () => {
        const { namespace, calls } = fakeNamespace();
        env.FAKE = namespace;
        setupDurableEvents({ events: fixtureEvents, binding: 'FAKE' });

        const note = NoteAggregateRoot.start();
        await note.add('Text').save();

        expect(calls.getByName).toContain('global');
        expect(calls.get).toEqual([]);
        expect(calls.idFromName).toEqual([]);
    });

    it('uses the namespace that jurisdiction() returns', async () => {
        // Local workerd does not support jurisdiction(), thus only a fake can test it.
        const { namespace, calls } = fakeNamespace();
        const jurisdictions = [];

        env.FAKE = {
            jurisdiction(name) {
                jurisdictions.push(name);
                return namespace;
            },
            getByName() {
                throw new Error('The namespace without the jurisdiction must not be used.');
            },
        };

        setupDurableEvents({ events: fixtureEvents, binding: 'FAKE', jurisdiction: 'eu' });

        const note = NoteAggregateRoot.start();
        await note.add('Text').save();

        expect(jurisdictions).toContain('eu');
        expect(new Set(jurisdictions)).toEqual(new Set(['eu']));
        expect(calls.getByName).toContain('global');
    });

    it('rejects a locationHint or a jurisdiction that is not a string that is not empty', () => {
        for (const value of ['', 5, {}, null, true]) {
            expect(() => setupDurableEvents({ events: fixtureEvents, locationHint: value })).toThrow('"locationHint" must be a string');
            expect(() => setupDurableEvents({ events: fixtureEvents, jurisdiction: value })).toThrow('"jurisdiction" must be a string');
        }
    });
});

describe('The store option', () => {
    it('is the default instance of the aggregates, replay(), redeliver(), and stats()', async () => {
        const store = `main-${ulid()}`;
        const seen = [];

        class Seen extends EventConsumer {
            handle(event) {
                seen.push(`${event.meta.type}@${event.meta.version}`);
            }
        }

        setupDurableEvents({ events: fixtureEvents, consumers: [Seen], store });
        const user = UserAggregateRoot.start();
        await user.create('otar@example.com', 'hash').save();

        expect((await env.EVENT_STORE.getByName(store).load(user.ulid)).rows).toHaveLength(1);
        expect(await stats()).toMatchObject({ lastSequence: 1, pendingDeliveries: 0 });
        expect(await stats({ store: 'another-instance' })).toMatchObject({ lastSequence: 0 });

        seen.length = 0;
        expect(await replay()).toMatchObject({ events: 1, done: true });
        expect(seen).toEqual(['UserCreated@1']);

        // A stopped delivery in the default instance.
        const stoppedUlid = ulid();
        await env.EVENT_STORE.getByName(store).append('UserAggregateRoot', stoppedUlid, 0, [
            storedEvent(1, 'UserCreated', { email: 'b@example.com', passwordHash: 'hash' }),
        ], { token: 'stopped' });
        await expireLeases(store);

        seen.length = 0;
        expect(await redeliver()).toMatchObject({ aggregates: 1, events: 1 });
        expect(seen).toEqual(['UserCreated@1']);
    });

    it('rejects a store that is not a string that is not empty', () => {
        for (const value of ['', 5, {}, null]) {
            expect(() => setupDurableEvents({ events: fixtureEvents, store: value })).toThrow('"store" must be the name');
        }
    });

    it('rejects an unknown option of stats(), and a store that is not a name', async () => {
        await expect(stats({ colour: 'red' })).rejects.toMatchObject({ code: 'USAGE' });
        await expect(stats({ store: '' })).rejects.toMatchObject({ code: 'USAGE' });
        await expect(redeliver({ store: null })).rejects.toMatchObject({ code: 'USAGE' });
    });
});
