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
