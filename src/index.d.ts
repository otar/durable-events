import type { DurableObject } from 'cloudflare:workers';

/** The metadata that the library adds to each event. */
export interface EventMeta {
    readonly eventUlid: string;
    /** The event name: the class name of the event. */
    readonly type: string;
    readonly aggregateType: string;
    readonly aggregateUlid: string;
    /** The name of the event store instance: 'global', the name of store() or storeName, or the ULID for 'per-aggregate'. */
    readonly store: string;
    /** The version of the aggregate after this event. The first event has version 1. */
    readonly version: number;
    /** An ISO 8601 time. */
    readonly createdAt: string;
    /** The metadata of withMetadata(), for example the actor or the request ID. An empty object if there is none. */
    readonly custom: Readonly<Record<string, unknown>>;
}

/** An event as the aggregate and the consumers get it: a frozen copy with `meta`. */
export type Recorded<E extends object = object> = Readonly<E> & { readonly meta: EventMeta };

/** The metadata of an event that a log can keep: no payload. */
export type EventSummary = Pick<EventMeta, 'eventUlid' | 'type' | 'aggregateUlid' | 'version'>;

/**
 * Base class for aggregates. Make an aggregate only with load() or start().
 */
export class AggregateRoot {
    /**
     * The event store, if the code does not name one with store() or storeName.
     * 'global': one event store for all aggregates. 'per-aggregate': one event store for each aggregate.
     */
    static defaultStore: string;

    /** The name of one event store instance for all aggregates of this class. It replaces defaultStore. */
    static storeName: string | undefined;

    /** Name of the Durable Object binding. The default comes from setupDurableEvents(). */
    static binding: string | undefined;

    /** The earlier names of the class. Stored events with these names load as the class. */
    static formerNames?: readonly string[];

    /**
     * Loads all events of an aggregate from its default event store, and calls applyEvents() for each event.
     * For an unknown ULID, it returns an empty aggregate.
     */
    static load<T extends AggregateRoot>(this: new () => T, aggregateUlid: string): Promise<T>;

    /**
     * Returns the stored events of an aggregate as a frozen array, in version order, after the upcasters.
     * For an unknown ULID, it returns an empty array.
     */
    static history(aggregateUlid: string, options?: HistoryOptions): Promise<readonly Recorded[]>;

    /**
     * Returns a new, empty aggregate, without a call to the event store. If the ULID has events already,
     * save() throws a ConcurrencyError.
     */
    static start<T extends AggregateRoot>(this: new () => T, aggregateUlid?: string): T;

    /**
     * Returns an aggregate with the given events applied, without the event store, for example in a test.
     * The events get the versions 1, 2, and more. An event from the library, for example from history(),
     * keeps its eventUlid, store, createdAt, and custom metadata. The aggregate cannot save.
     */
    static fromHistory<T extends AggregateRoot>(this: new () => T, aggregateUlid: string, events: readonly object[]): T;

    /**
     * Erases the payloads of all events of an aggregate, and calls forget() of each consumer.
     * Returns the number of erased events.
     */
    static forget(aggregateUlid: string): Promise<number>;

    /**
     * Delivers the events of an aggregate that not all consumers got, for example after a consumer error.
     * Returns the number of delivered events.
     */
    static redeliver(aggregateUlid: string): Promise<number>;

    /**
     * Selects the event store by name: store(`tenant-${tenantId}`).load(ulid).
     * Use the same name for an aggregate each time.
     */
    static store<T extends AggregateRoot>(this: new () => T, name: string): AggregateStore<T>;

    readonly ulid: string;
    readonly version: number;

    /** The events that recordThat() added and save() did not store yet. */
    readonly unsavedEvents: readonly Recorded[];

    /** Changes the state for one event. Write this method in your aggregate. */
    applyEvents(event: Recorded): void;

    /**
     * Adds metadata to each later event of this object, as event.meta.custom. A second call adds its keys,
     * and a key replaces the same key of an earlier call. The values must be JSON values.
     */
    withMetadata(metadata: object): this;

    /**
     * Adds the metadata to a copy of the event, applies the copy, and adds it to the new events.
     * The event object of your code does not change.
     */
    recordThat(event: object): this;

    /** Stores the new events, then gives the events to the consumers. */
    save(): Promise<this>;
}

/** The methods of AggregateRoot.store(name): the same operations on a named event store. */
export interface AggregateStore<T extends AggregateRoot> {
    load(aggregateUlid: string): Promise<T>;
    history(aggregateUlid: string, options?: HistoryOptions): Promise<readonly Recorded[]>;
    start(aggregateUlid?: string): T;
    forget(aggregateUlid: string): Promise<number>;
    redeliver(aggregateUlid: string): Promise<number>;
}

export interface HistoryOptions {
    /** Give only the events after this version. The default is 0. */
    after?: number;
    /** Give only the events up to this version. The default is the last version. */
    until?: number;
}

/**
 * Base class for consumers. After save() stores new events, the library gives them to each
 * consumer: in version order for each aggregate, and at least one time.
 */
export class EventConsumer {
    /**
     * true: if this consumer fails, the other consumers still get the events, and this consumer
     * does not get them again. Repair its data with replay().
     */
    static independent: boolean;

    /** false: replay() does not run this consumer, for example a consumer that sends emails. */
    static replay: boolean;

    handle(event: Recorded): void | Promise<void>;

    /**
     * Optional. If the consumer has it, the library calls it one time for each group of events,
     * not handle() for each event.
     */
    handleAll?(events: readonly Recorded[]): void | Promise<void>;

    /** forget() of an aggregate calls this method. Erase the data of the aggregate here. */
    forget(aggregateUlid: string, aggregateType: string): void | Promise<void>;
}

export interface SetupDurableEventsOptions {
    /** A Vite glob object of the event files, or a function that imports the event file of a name. */
    events: Record<string, unknown> | ((name: string) => Promise<unknown>);
    /** An array of consumer classes, or a Vite glob object of consumer files. */
    consumers?: Record<string, unknown> | ReadonlyArray<new () => EventConsumer>;
    /** Name of the Durable Object binding of the event store. */
    binding?: string;
    locationHint?: string;
    jurisdiction?: string;
}

/** Sets the events, the consumers, and the event store binding. Call it before you use an aggregate. */
export function setupDurableEvents(options: SetupDurableEventsOptions): void;

export interface ReplayOptions {
    /** Consumer classes to run. The default is all consumers that do not have static replay = false. */
    consumers?: ReadonlyArray<new () => EventConsumer>;
    /** The name of the event store instance. The default is 'global'. */
    store?: string;
    binding?: string;
    /** Start after this sequence number. */
    after?: number;
    /** The maximum number of events. */
    limit?: number;
}

export interface ReplayResult {
    /** The last sequence number, for the next call with `after`. */
    lastSequence: number;
    events: number;
}

/** Gives the stored events of one event store instance to consumers again, in the order of storage. */
export function replay(options?: ReplayOptions): Promise<ReplayResult>;

export interface RedeliverOptions {
    store?: string;
    binding?: string;
    /** The maximum number of aggregates. */
    limit?: number;
}

export interface RedeliverResult {
    aggregates: number;
    events: number;
    errors: Array<{ aggregateUlid: string; error: unknown }>;
}

/** Delivers the events that not all consumers got, for the aggregates of one event store instance. */
export function redeliver(options?: RedeliverOptions): Promise<RedeliverResult>;

export type DurableEventsErrorCode =
    | 'INVALID_ULID'
    | 'AGGREGATE_TYPE_MISMATCH'
    | 'AGGREGATE_FORGOTTEN'
    | 'PAYLOAD_TOO_LARGE'
    | 'UNKNOWN_EVENT'
    | 'CONCURRENCY'
    | 'CONSUMER_FAILED'
    | 'USAGE';

/** The base class of all errors that the library throws. Use `code` to select an action. */
export class DurableEventsError extends Error {
    constructor(code: DurableEventsErrorCode, message?: string, options?: { cause?: unknown });
    readonly code: DurableEventsErrorCode;
}

/** Another request stored events for the same aggregate first. Load the aggregate again. */
export class ConcurrencyError extends DurableEventsError {
    constructor(details: {
        aggregateType: string;
        aggregateUlid: string;
        expectedVersion: number;
        actualVersion: number;
        storedEvents?: Recorded[];
    });
    readonly code: 'CONCURRENCY';
    readonly aggregateType: string;
    readonly aggregateUlid: string;
    readonly expectedVersion: number;
    readonly actualVersion: number;
    /** The new events of this save() that are stored. Not enumerable. */
    storedEvents: Recorded[];
}

/** A failed consumer call, with the data for a log. */
export interface ConsumerErrorLog {
    name: string;
    code: 'CONSUMER_FAILED';
    message: string;
    consumer: string;
    aggregateUlid: string | undefined;
    event: EventSummary | null;
    cause: { name: string; message: string } | string;
    failures: Array<{
        consumer: string;
        event: EventSummary | null;
        cause: { name: string; message: string } | string;
    }>;
    undelivered: EventSummary[];
    resumeAfter?: number;
}

/** A consumer threw an error. The events are stored. */
export class ConsumerError extends DurableEventsError {
    constructor(details: {
        consumer: string;
        event?: Recorded | null;
        events?: Recorded[];
        cause?: unknown;
        failures?: Array<{ consumer: string; event?: Recorded | null; cause: unknown }>;
        undelivered?: EventSummary[];
        aggregateUlid?: string;
        resumeAfter?: number;
    });
    readonly code: 'CONSUMER_FAILED';
    /** The class name of the first consumer that failed. */
    readonly consumer: string;
    readonly aggregateUlid: string | undefined;
    /** The events whose delivery is not complete, without payloads. The next save() or redeliver() delivers them. */
    undelivered: EventSummary[];
    /** For replay(): all consumers have the events up to this sequence number. */
    resumeAfter?: number;
    /** The event that failed. Not enumerable, because it has the payload. */
    event: Recorded | null;
    /** The events of the failed call. Not enumerable. */
    events: Recorded[];
    /** All consumers that failed. Not enumerable. */
    failures: Array<{ consumer: string; event: Recorded | null; cause: unknown }>;
    /** The data for a log, without payloads. */
    toJSON(): ConsumerErrorLog;
}

/** A row of the event store. */
export interface StoredEvent {
    event_ulid: string;
    aggregate_type: string;
    version: number;
    type: string;
    schema_version: number;
    /** JSON text. */
    payload: string;
    created_at: string;
    /** JSON text of meta.custom, or null if there is none. */
    metadata: string | null;
}

/** A row of readAll(): with the sequence number and the aggregate. */
export interface StoredEventWithSequence extends StoredEvent {
    sequence: number;
    aggregate_ulid: string;
}

export interface AppendEvent {
    eventUlid: string;
    version: number;
    type: string;
    schemaVersion?: number;
    /** JSON text. */
    payload: string;
    /** JSON text of meta.custom, or null if there is none. */
    metadata?: string | null;
    createdAt: string;
}

export type AppendResult =
    | { stored: true; lastVersion: number; delivery?: { delivered: number } | null }
    | { stored: false; forgotten?: true; lastVersion: number; storedCount: number };

/**
 * The Durable Object that keeps the events. Export it from your Worker entry.
 */
export class EventStore<Env = unknown> extends DurableObject<Env> {
    /** Returns one page of the events of an aggregate after a version, up to an optional last version. */
    load(aggregateUlid: string, afterVersion?: number, untilVersion?: number): {
        rows: StoredEvent[];
        complete: boolean;
        forgotten?: true;
    };

    /**
     * Stores the events of an aggregate, if the aggregate has the expected version.
     * With options.token, it also gives the delivery lease of the aggregate, if the lease is free.
     */
    append(
        aggregateType: string,
        aggregateUlid: string,
        expectedVersion: number,
        events: AppendEvent[],
        options?: { token: string },
    ): AppendResult;

    /**
     * Records that the holder of the lease delivered the events up to a version.
     * Returns the next page of events to deliver. With release, the lease is free at once.
     */
    ack(aggregateUlid: string, token: string, deliveredVersion: number, release?: boolean): {
        owned: boolean;
        rows: StoredEvent[];
    };

    /** Takes the delivery lease of an aggregate for redeliver(), if the aggregate has events to deliver. */
    claim(aggregateUlid: string, token: string): {
        claimed: boolean;
        busy?: true;
        delivered?: number;
        rows: StoredEvent[];
    };

    /** Returns the aggregates that have events to deliver and no active delivery. The oldest first. */
    undelivered(limit?: number): Array<{ aggregateUlid: string; aggregateType: string }>;

    /** Returns one page of all events of this instance after a sequence number, in the order of storage. */
    readAll(afterSequence?: number, limit?: number): { rows: StoredEventWithSequence[]; complete: boolean };

    /**
     * Erases the payloads and the metadata of all events of an aggregate. The versions stay.
     * activeLease is the token of a delivery that runs now. That delivery stops at its next ack().
     */
    forget(aggregateUlid: string, aggregateTypes?: string[]):
        | { forgotten: true; events: number; activeLease: string | null }
        | { forgotten: false; aggregateType: string };

    /** Returns the token of the delivery that runs now for a forgotten aggregate, or null. */
    activeLease(aggregateUlid: string): string | null;

    /** Returns the size of the database in bytes, the last sequence number, and the aggregates with events to deliver. */
    stats(): { databaseSize: number; lastSequence: number; pendingDeliveries: number };
}

/** The meta values of testEvent(). The type always comes from the class of the event. */
export interface TestEventMeta {
    /** The default is a new ULID. */
    eventUlid?: string;
    /** The default is 'TestAggregateRoot'. */
    aggregateType?: string;
    /** The default is a new ULID. */
    aggregateUlid?: string;
    /** The default is 'global'. */
    store?: string;
    /** The default is 1. */
    version?: number;
    /** The default is the current time. */
    createdAt?: string;
    /** The default is an empty object. */
    custom?: object;
}

/**
 * For tests: returns the frozen copy of an event with meta, the same as a consumer gets it.
 * Production code records events with recordThat().
 */
export function testEvent<E extends object>(event: E, meta?: TestEventMeta): Recorded<E>;

/** Makes a new ULID: 10 characters of time, then 16 random characters. */
export function ulid(): string;

/**
 * Accepts only the canonical form: 26 capital Crockford base32 characters.
 * A boolean, not a type guard: a string that is not a ULID is still a string.
 */
export function isUlid(value: unknown): boolean;
