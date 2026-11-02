import { EventConsumer } from '../../../src/index.js';

// Fails for one email address. It runs first, because Vite sorts the files by name.
export default class FailingConsumer extends EventConsumer {
    async handle(event) {
        if (event.email === 'fail@example.com') {
            throw new Error('Consumer failure for the test.');
        }
    }
}
