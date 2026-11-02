import { EventConsumer } from '../../../src/index.js';

export const received = [];

export default class RecordingConsumer extends EventConsumer {
    handle(event) {
        received.push(event);
    }
}
