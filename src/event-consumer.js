/**
 * Base class for consumers. After save() stores new events, the library gives them to each
 * consumer: in version order for each aggregate, and at least one time.
 *
 * If a consumer fails, the other consumers continue. The failed consumer gets the missing events of that
 * aggregate later, in version order, in a catch-up.
 *
 * A consumer can also have the method handleAll(events). Then the library calls handleAll()
 * one time for each group of events, not handle() for each event. Use it for a batch, for example env.DB.batch().
 * If handleAll() throws, the library gives the same events again, one event for each call, to find the failed event.
 */
export class EventConsumer {
    /**
     * false: replay() does not run this consumer, for example a consumer that sends emails.
     */
    static replay = true;

    handle(event) {}

    /**
     * forget() of an aggregate calls this method. Erase the data of the aggregate here.
     */
    forget(aggregateUlid, aggregateType) {}

    // A consumer can also have the method reset({ store }). rebuild() with reset: true calls it one time,
    // before the first event. It must erase the data of the consumer for that event store instance.
}
