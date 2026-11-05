import { env } from 'cloudflare:workers';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { AggregateRoot, ConcurrencyError, DurableEventsError, EventConsumer, configure, ulid } from '../src/index.js';
import NoteAggregateRoot from './fixtures/aggregates/NoteAggregateRoot.js';
import UserAggregateRoot from './fixtures/aggregates/UserAggregateRoot.js';
import { received } from './fixtures/consumers/RecordingConsumer.js';
import UserCreated from './fixtures/events/UserCreated.js';
import UserMarkedActive from './fixtures/events/UserMarkedActive.js';
import { storedEvent } from './helpers.js';

const eventGlob = () => import.meta.glob('./fixtures/events/*.js', { eager: true, import: 'default' });

beforeEach(() => {
    configure({
        events: eventGlob(),
        consumers: import.meta.glob('./fixtures/consumers/*.js', { eager: true, import: 'default' }),
    });
    received.length = 0;
});

afterEach(() => {
    delete env.GAPPY_STORE;
});

// Runs a sync or async function and returns its error. Each library error is a DurableEventsError with a code.
async function caught(run, code) {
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

// An aggregate that fails in applyEvents() for UserMarkedActive when its flag is set.
class FragileUserAggregateRoot extends UserAggregateRoot {
    static failing = false;

    applyEvents(event) {
        if (FragileUserAggregateRoot.failing && event instanceof UserMarkedActive) {
            throw new Error('cannot apply');
        }

        super.applyEvents(event);
    }
}

// Stores its events in the named instance, instead of the default one.
class NamedUserAggregateRoot extends UserAggregateRoot {
    static storeName = 'named-users';
}

// Uses the binding GAPPY_STORE. The tests put a fake binding there.
class GappyNoteAggregateRoot extends NoteAggregateRoot {
    static binding = 'GAPPY_STORE';
}

describe('AggregateRoot.start()', () => {
    it('returns an empty aggregate with a new ULID, without a call to the event store', async () => {
        // A binding that does not exist: each call to the event store would throw.
        class Offline extends UserAggregateRoot {
            static binding = 'MISSING_STORE';
        }

        const user = Offline.start();
        expect(user.version).toBe(0);
        expect(user.ulid).toMatch(/^[0-9A-HJKMNP-TV-Z]{26}$/);
        expect(user.unsavedEvents).toEqual([]);
        expect(Offline.start().ulid).not.toBe(user.ulid);
    });

    it('uses the given ULID, and save() stores the aggregate', async () => {
        const userUlid = ulid();
        const user = UserAggregateRoot.start(userUlid);
        expect(user.ulid).toBe(userUlid);

        await user.create('otar@example.com', 'hash').save();

        const loaded = await UserAggregateRoot.load(userUlid);
        expect(loaded.version).toBe(1);
        expect(loaded.email).toBe('otar@example.com');
    });

    it('throws a ConcurrencyError at save() if the ULID has events already', async () => {
        const userUlid = ulid();
        await UserAggregateRoot.start(userUlid).create('otar@example.com', 'hash').save();

        const again = UserAggregateRoot.start(userUlid).create('other@example.com', 'hash');
        const error = await caught(() => again.save(), 'CONCURRENCY');
        expect(error).toBeInstanceOf(ConcurrencyError);
        expect(error).toMatchObject({ expectedVersion: 0, actualVersion: 1 });
    });

    it('throws at once for a ULID that is not valid', () => {
        for (const invalid of ['not-a-ulid', '', 42, null]) {
            let error;

            try {
                UserAggregateRoot.start(invalid);
            } catch (caughtError) {
                error = caughtError;
            }

            expect(error).toBeInstanceOf(DurableEventsError);
            expect(error.code).toBe('INVALID_ULID');
        }
    });

    it('store(name).start() uses the named instance', async () => {
        const userUlid = ulid();
        await UserAggregateRoot.store('tenant-a').start(userUlid).create('otar@example.com', 'hash').save();

        expect((await env.EVENT_STORE.getByName('tenant-a').load(userUlid)).rows).toHaveLength(1);
        expect((await env.EVENT_STORE.getByName('global').load(userUlid)).rows).toHaveLength(0);
        expect((await UserAggregateRoot.store('tenant-a').load(userUlid)).version).toBe(1);
        expect((await UserAggregateRoot.load(userUlid)).version).toBe(0);
    });

    it('store(name) needs a name that is a string and not empty', async () => {
        for (const name of ['', 5, undefined]) {
            await caught(() => UserAggregateRoot.store(name), 'USAGE');
        }
    });
});

describe('AggregateRoot.fromHistory()', () => {
    it('applies the given events as versions 1 to n, with no unsaved events', () => {
        const user = UserAggregateRoot.fromHistory(ulid(), [new UserCreated('otar@example.com', 'hash'), new UserMarkedActive()]);

        expect(user.version).toBe(2);
        expect(user.email).toBe('otar@example.com');
        expect(user.active).toBe(true);
        expect(user.history.map((event) => event.meta.version)).toEqual([1, 2]);
        expect(user.unsavedEvents).toEqual([]);
    });

    it('shows the event of a command in unsavedEvents', () => {
        const user = UserAggregateRoot.fromHistory(ulid(), [new UserCreated('otar@example.com', 'hash')]);
        user.markActive();

        expect(user.unsavedEvents).toHaveLength(1);
        expect(user.unsavedEvents[0]).toBeInstanceOf(UserMarkedActive);
        expect(user.unsavedEvents[0].meta).toMatchObject({ type: 'UserMarkedActive', version: 2 });
    });

    it('cannot save', async () => {
        const user = UserAggregateRoot.fromHistory(ulid(), [new UserCreated('otar@example.com', 'hash')]);
        user.markActive();

        const error = await caught(() => user.save(), 'USAGE');
        expect(error.message).toContain('cannot save');
        expect(received).toEqual([]);
    });

    it('accepts one array of events for two calls', () => {
        const events = [new UserCreated('otar@example.com', 'hash'), new UserMarkedActive()];
        const first = UserAggregateRoot.fromHistory(ulid(), events);
        const second = UserAggregateRoot.fromHistory(ulid(), events);

        expect(first.version).toBe(2);
        expect(second.version).toBe(2);
        expect(second.email).toBe('otar@example.com');
    });

    it('throws for a value that is not an array', () => {
        for (const events of [undefined, new UserCreated('otar@example.com', 'hash'), 'events', new Set()]) {
            let error;

            try {
                UserAggregateRoot.fromHistory(ulid(), events);
            } catch (caughtError) {
                error = caughtError;
            }

            expect(error).toBeInstanceOf(DurableEventsError);
            expect(error.code).toBe('USAGE');
        }
    });
});

describe('unsavedEvents', () => {
    it('is a frozen array of the recorded copies, and empty after save()', async () => {
        const user = UserAggregateRoot.start();
        const event = new UserCreated('otar@example.com', 'hash');
        user.recordThat(event);

        const unsaved = user.unsavedEvents;
        expect(Object.isFrozen(unsaved)).toBe(true);
        expect(unsaved).toHaveLength(1);
        expect(unsaved[0]).not.toBe(event);
        expect(unsaved[0]).toBeInstanceOf(UserCreated);
        expect(Object.isFrozen(unsaved[0])).toBe(true);
        expect(unsaved[0].email).toBe('otar@example.com');
        expect(event.meta).toBeUndefined();
        expect(() => unsaved.push(event)).toThrow(TypeError);

        await user.save();
        expect(user.unsavedEvents).toEqual([]);
        // The array that the code got before is a snapshot.
        expect(unsaved).toHaveLength(1);
    });
});

describe('reserved names', () => {
    for (const name of ['version', 'ulid', 'unsavedEvents', 'recordThat', 'save']) {
        it(`throws for an own field ${name}, at load() and at start()`, async () => {
            class Clash extends AggregateRoot {
                [name] = 'mine';
            }

            const loadError = await caught(() => Clash.load(ulid()), 'USAGE');
            expect(loadError.message).toContain(`"${name}"`);
            await caught(() => Clash.start(), 'USAGE');
        });
    }

    it('allows a method on the prototype that calls super', async () => {
        class Wrapped extends UserAggregateRoot {
            saves = 0;

            save() {
                this.saves++;

                return super.save();
            }
        }

        const userUlid = ulid();
        const user = Wrapped.start(userUlid);
        await user.create('otar@example.com', 'hash').save();

        expect(user.saves).toBe(1);
        expect((await Wrapped.load(userUlid)).version).toBe(1);
    });
});

describe('class checks', () => {
    it('does not load on the base class', async () => {
        const error = await caught(() => AggregateRoot.load(ulid()), 'USAGE');
        expect(error.message).toContain('call this method on your aggregate class');
    });

    it('gives the map() hint for a detached call', async () => {
        const load = UserAggregateRoot.load;
        const start = UserAggregateRoot.start;

        expect((await caught(() => load(ulid()), 'USAGE')).message).toContain('map()');
        expect((await caught(() => start(), 'USAGE')).message).toContain('map()');
    });

    it('throws for a class without a name', async () => {
        const Anonymous = [class extends AggregateRoot {}][0];
        expect(Anonymous.name).toBe('');

        const error = await caught(() => Anonymous.load(ulid()), 'USAGE');
        expect(error.message).toContain('needs a name');
        await caught(() => Anonymous.start(), 'USAGE');
    });

    it('explains the rename of "static store" from version 0.1', async () => {
        class OldStyle extends AggregateRoot {
            static store = 'per-aggregate';
        }

        const error = await caught(() => OldStyle.load(ulid()), 'USAGE');
        expect(error.message).toContain('OldStyle.store is not the store() method');
    });

    it('throws for a class with static defaultStore, also an inherited one', async () => {
        class PerAggregate extends UserAggregateRoot {
            static defaultStore = 'per-aggregate';
        }

        class InheritsIt extends PerAggregate {}

        const error = await caught(() => PerAggregate.load(ulid()), 'USAGE');
        expect(error.message).toContain('static defaultStore');
        expect(error.message).toContain('storeName = null');

        await caught(() => InheritsIt.load(ulid()), 'USAGE');
        expect(() => InheritsIt.start()).toThrow('static defaultStore');
        expect(() => InheritsIt.store('x')).toThrow('static defaultStore');
        await caught(() => PerAggregate.forget(ulid()), 'USAGE');
    });
});

describe('storeName', () => {
    it('selects the event store instance for all aggregates of the class', async () => {
        const first = ulid();
        const second = ulid();
        await NamedUserAggregateRoot.start(first).create('a@example.com', 'hash').save();
        await NamedUserAggregateRoot.start(second).create('b@example.com', 'hash').save();

        const named = env.EVENT_STORE.getByName('named-users');
        expect((await named.load(first)).rows).toHaveLength(1);
        expect((await named.load(second)).rows).toHaveLength(1);
        expect((await env.EVENT_STORE.getByName('global').load(first)).rows).toHaveLength(0);
        expect((await NamedUserAggregateRoot.load(second)).email).toBe('b@example.com');
    });

    it('wins over the store of configure(), and store() wins over storeName', async () => {
        configure({ events: eventGlob(), store: 'configured' });

        class WinnerAggregateRoot extends UserAggregateRoot {
            static storeName = 'winner';
        }

        const userUlid = ulid();
        await WinnerAggregateRoot.start(userUlid).create('a@example.com', 'hash').save();
        const otherUlid = ulid();
        await WinnerAggregateRoot.store('other').start(otherUlid).create('b@example.com', 'hash').save();

        expect((await env.EVENT_STORE.getByName('winner').load(userUlid)).rows).toHaveLength(1);
        expect((await env.EVENT_STORE.getByName('configured').load(userUlid)).rows).toHaveLength(0);
        expect((await env.EVENT_STORE.getByName('other').load(otherUlid)).rows).toHaveLength(1);
    });

    it('rejects a storeName that is not a string, and accepts null', async () => {
        class NumberName extends UserAggregateRoot {
            static storeName = 7;
        }

        expect(() => NumberName.start()).toThrow('storeName must be a string');
    });

    it('throws for a storeName that is not a string, or empty', async () => {
        for (const storeName of [42, '', null, {}]) {
            class Bad extends UserAggregateRoot {
                static storeName = storeName;
            }

            const error = await caught(() => Bad.load(ulid()), 'USAGE');
            expect(error.message).toContain('storeName');
            await caught(() => Bad.start(), 'USAGE');
        }
    });
});

describe('a broken aggregate', () => {
    it('throws USAGE with the first error as cause after applyEvents() failed in recordThat()', async () => {
        const userUlid = ulid();
        const user = FragileUserAggregateRoot.start(userUlid);
        user.create('otar@example.com', 'hash');

        FragileUserAggregateRoot.failing = true;

        try {
            let first;

            try {
                user.markActive();
            } catch (error) {
                first = error;
            }

            expect(first.message).toBe('cannot apply');

            const second = await caught(() => user.recordThat(new UserCreated('x@example.com', 'hash')), 'USAGE');
            expect(second.cause).toBe(first);

            const saving = await caught(() => user.save(), 'USAGE');
            expect(saving.cause).toBe(first);
            expect(received).toEqual([]);

            // Nothing is stored, and load() makes a correct object.
            const loaded = await FragileUserAggregateRoot.load(userUlid);
            expect(loaded.version).toBe(0);
        } finally {
            FragileUserAggregateRoot.failing = false;
        }
    });

    it('names the event in the error when applyEvents() throws during load()', async () => {
        const userUlid = ulid();
        const user = FragileUserAggregateRoot.start(userUlid);
        await user.create('otar@example.com', 'hash').markActive().save();
        const [created, marked] = received;

        FragileUserAggregateRoot.failing = true;

        try {
            const error = await caught(() => FragileUserAggregateRoot.load(userUlid), 'USAGE');
            expect(error.message).toContain(marked.meta.eventUlid);
            expect(error.message).toContain('UserMarkedActive');
            expect(error.message).toContain('version 2');
            expect(error.message).not.toContain(created.meta.eventUlid);
            expect(error.cause).toBeInstanceOf(Error);
            expect(error.cause.message).toBe('cannot apply');
        } finally {
            FragileUserAggregateRoot.failing = false;
        }
    });
});

describe('a gap in the stored versions', () => {
    it('makes load() throw', async () => {
        // A binding in front of EVENT_STORE that removes the second row of each load() page.
        env.GAPPY_STORE = {
            getByName(name) {
                const stub = env.EVENT_STORE.getByName(name);

                return new Proxy({}, {
                    get(target, property) {
                        if (property === 'then') {
                            return undefined;
                        }

                        return async (...args) => {
                            const result = await stub[property](...args);

                            if (property === 'load' && result.rows?.length > 1) {
                                return { ...result, rows: result.rows.filter((row, index) => index !== 1) };
                            }

                            return result;
                        };
                    },
                });
            },
        };

        const noteUlid = ulid();
        await GappyNoteAggregateRoot.start(noteUlid).add('one').add('two').add('three').save();

        const error = await caught(() => GappyNoteAggregateRoot.load(noteUlid), 'USAGE');
        expect(error.message).toContain('gap');
        expect(error.message).toContain('version 3 comes after version 1');
    });
});

describe('error codes', () => {
    it('uses the documented code for each error', async () => {
        // INVALID_ULID
        await caught(() => UserAggregateRoot.load('nope'), 'INVALID_ULID');

        // PAYLOAD_TOO_LARGE, in recordThat()
        const user = UserAggregateRoot.start();
        await caught(() => user.recordThat(new UserCreated('x'.repeat(2_000_000), 'hash')), 'PAYLOAD_TOO_LARGE');
        expect(user.unsavedEvents).toEqual([]);

        // AGGREGATE_TYPE_MISMATCH
        const userUlid = ulid();
        await UserAggregateRoot.start(userUlid).create('otar@example.com', 'hash').save();
        await caught(() => NoteAggregateRoot.store('global').load(userUlid), 'AGGREGATE_TYPE_MISMATCH');

        // UNKNOWN_EVENT: a stored event without a class
        const unknownUlid = ulid();
        await env.EVENT_STORE.getByName('global').append('UserAggregateRoot', unknownUlid, 0, [storedEvent(1, 'NoSuchEvent', {})]);
        await caught(() => UserAggregateRoot.load(unknownUlid), 'UNKNOWN_EVENT');

        // AGGREGATE_FORGOTTEN
        await UserAggregateRoot.forget(userUlid);
        await caught(() => UserAggregateRoot.load(userUlid), 'AGGREGATE_FORGOTTEN');

        // CONCURRENCY
        const concurrentUlid = ulid();
        await UserAggregateRoot.start(concurrentUlid).create('a@example.com', 'hash').save();
        await caught(() => UserAggregateRoot.start(concurrentUlid).create('b@example.com', 'hash').save(), 'CONCURRENCY');

        // USAGE
        await caught(() => UserAggregateRoot.fromHistory(ulid(), null), 'USAGE');
    });
});

describe('configure()', () => {
    it('checks that the build tool kept the class names', () => {
        Object.defineProperty(EventConsumer, 'name', { value: 'x', configurable: true });

        try {
            expect(() => configure({ events: eventGlob() })).toThrow('the build tool changed the class names');

            try {
                configure({ events: eventGlob() });
            } catch (error) {
                expect(error).toBeInstanceOf(DurableEventsError);
                expect(error.code).toBe('USAGE');
            }
        } finally {
            Object.defineProperty(EventConsumer, 'name', { value: 'EventConsumer', configurable: true });
        }

        expect(() => configure({ events: eventGlob() })).not.toThrow();
    });
});

describe('save() without a Vite glob', () => {
    it('throws for an event of a look-alike class, and stores nothing', async () => {
        configure({ events: (name) => import(`./fixtures/events/${name}.js`) });

        // Another class with the name of an event class from the events folder.
        const Alike = { UserCreated: class UserCreated {} }.UserCreated;
        expect(Alike.name).toBe('UserCreated');
        expect(Alike).not.toBe(UserCreated);

        const userUlid = ulid();
        const user = UserAggregateRoot.start(userUlid);
        user.recordThat(new Alike());

        const error = await caught(() => user.save(), 'USAGE');
        expect(error.message).toContain('is not the event class from the events folder');
        expect((await env.EVENT_STORE.getByName('global').load(userUlid)).rows).toEqual([]);
    });
});

describe('save() without a Vite glob, for a class that the events function cannot import', () => {
    it('throws USAGE, because the error is in the code and not in the stored data', async () => {
        configure({ events: (name) => import(`./fixtures/events/${name}.js`) });

        class Unlisted {}

        const user = UserAggregateRoot.start();
        user.recordThat(new Unlisted());

        const error = await caught(() => user.save(), 'USAGE');
        expect(error.message).toContain('Unlisted is not an event class from the events folder');
        expect(error.cause.code).toBe('UNKNOWN_EVENT');
    });
});

describe('recordThat() with an object without a class', () => {
    it('throws USAGE, and the aggregate stays usable', async () => {
        const user = UserAggregateRoot.start();

        const error = await caught(() => user.recordThat(Object.create(null)), 'USAGE');
        expect(error.message).toContain('recordThat() needs an object of an event class');
        expect(user.version).toBe(0);
        expect(user.unsavedEvents).toEqual([]);

        await user.create('otar@example.com', 'hash').save();
        expect((await UserAggregateRoot.load(user.ulid)).version).toBe(1);
    });
});
