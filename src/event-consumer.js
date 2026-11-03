/**
 * Base class for consumers. After save() stores new events, the library gives them to each
 * consumer: in version order for each aggregate, and at least one time.
 *
 * A consumer can also have the method handleAll(events). Then the library calls handleAll()
 * one time for each group of events, not handle() for each event. Use it for a batch, for example env.DB.batch().
 */
export class EventConsumer {
    /**
     * true: if this consumer fails, the other consumers still get the events, and this consumer
     * does not get them again. Repair its data with replay().
     */
    static independent = false;

    /**
     * false: replay() does not run this consumer, for example a consumer that sends emails.
     */
    static replay = true;

    handle(event) {}

    /**
     * forget() of an aggregate calls this method. Erase the data of the aggregate here.
     */
    forget(aggregateUlid, aggregateType) {}
}
