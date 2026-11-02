/**
 * Another request stored events for the same aggregate first. Nothing is stored.
 */
export class ConcurrencyError extends Error {
    constructor(message) {
        super(message);
        this.name = 'ConcurrencyError';
    }
}

/**
 * A consumer failed. The events are stored.
 */
export class ConsumerError extends Error {
    constructor(consumer, event, cause) {
        super(
            `durable-events: consumer ${consumer} failed for event ${event.meta.eventUlid} (${event.meta.type}). The events are stored.`,
            { cause },
        );
        this.name = 'ConsumerError';
        this.consumer = consumer;
        this.event = event;
    }
}
