import { EventConsumer } from '../../../src/index.js';

// Fails for one email address. It runs first, because setupDurableEvents() sorts the paths of the glob, and F comes before R.
export default class FailingConsumer extends EventConsumer {
    async handle(event) {
        if (event.email === 'fail@example.com') {
            throw new Error('Consumer failure for the test.');
        }
    }
}
