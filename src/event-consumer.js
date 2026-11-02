/**
 * Base class for consumers. After save() stores new events, the library
 * calls handle() of each consumer for each new event.
 */
export class EventConsumer {
    handle(event) {}
}
