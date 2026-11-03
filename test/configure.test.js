import { describe, expect, it } from 'vitest';
import { configure, ulid } from '../src/index.js';
import UserAggregateRoot from './fixtures/aggregates/UserAggregateRoot.js';
import UserCreated from './fixtures/events/UserCreated.js';
import UserMarkedActive from './fixtures/events/UserMarkedActive.js';

describe('configure()', () => {
    it('needs the events option', () => {
        expect(() => configure()).toThrow('needs the "events" option');
    });

    it('rejects a class name that is not the file name', () => {
        expect(() => configure({ events: { './events/UserRemoved.js': UserCreated } })).toThrow('named UserRemoved');
    });

    it('rejects a consumer that does not extend EventConsumer', () => {
        class Mailer {}
        expect(() => configure({ events: {}, consumers: [Mailer] })).toThrow('Mailer must be a class that extends EventConsumer');

        // A Vite glob without import: 'default' gives modules, not classes.
        const modules = { './consumers/Mailer.js': { default: Mailer } };
        expect(() => configure({ events: {}, consumers: modules })).toThrow("the consumer ./consumers/Mailer.js must be a class that extends EventConsumer. For a Vite glob, use import.meta.glob('./folder/*.js', { eager: true, import: 'default' })");
        expect(() => configure({ events: {}, consumers: [undefined] })).toThrow('the consumer 0 must be a class that extends EventConsumer');
    });

    it('rejects upcasters that are not an array of functions', () => {
        class TaskAdded {
            static upcasters = 'not an array';
        }

        expect(() => configure({ events: { './events/TaskAdded.js': TaskAdded } })).toThrow('TaskAdded.upcasters must be an array of functions');
    });

    it('rejects a former name that another event uses', () => {
        class TaskAdded {}
        class TaskCreated {
            static formerNames = ['TaskAdded'];
        }

        const events = { './events/TaskAdded.js': TaskAdded, './events/TaskCreated.js': TaskCreated };
        expect(() => configure({ events })).toThrow('TaskCreated.formerNames has TaskAdded, but another event uses this name');
    });

    it('loads the event classes with a function', async () => {
        configure({ events: (name) => import(`./fixtures/events/${name}.js`) });

        const userUlid = ulid();
        await (await UserAggregateRoot.load(userUlid)).create('otar@example.com', 'hash').markActive().save();

        const user = await UserAggregateRoot.load(userUlid);
        expect(user.active).toBe(true);
        expect(user.history[1]).toBeInstanceOf(UserMarkedActive);
    });
});
