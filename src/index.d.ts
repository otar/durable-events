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
export type EventSummary = Pick<EventMeta, 'eventUlid' | 'type' | 'aggregateType' | 'aggregateUlid' | 'store' | 'version'>;

/**
 * Base class for aggregates. Make an aggregate only with load() or start().
 */
export class AggregateRoot {
    /**
     * The name of one event store instance for all aggregates of this class. Without it, the class uses the
     * store of setupDurableEvents(). null: each call needs store(name).
     */
    static storeName: string | null | undefined;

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
     * Delivers the events of an aggregate that not all consumers got, for example after a consumer error:
     * the stopped delivery, then the catch-up of each consumer that is behind. Returns the number of delivered events.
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
 * consumer: in version order for each aggregate, and at least one time. If a consumer fails, the other
 * consumers continue, and the failed consumer gets the missing events later, in a catch-up.
 */
export class EventConsumer {
    /** false: replay() does not run this consumer, for example a consumer that sends emails. */
    static replay: boolean;

    handle(event: Recorded): void | Promise<void>;

    /**
     * Optional. If the consumer has it, the library calls it one time for each group of events,
     * not handle() for each event. If the call throws, the library gives the same events again,
     * one event for each call, to find the failed event.
     */
    handleAll?(events: readonly Recorded[]): void | Promise<void>;

    /**
     * forget() of an aggregate calls this method. Erase the data of the aggregate here. aggregateType is the
     * class name. In a call from rebuild(), it is the stored aggregate type, which can be a former name.
     */
    forget(aggregateUlid: string, aggregateType: string): void | Promise<void>;

    /**
     * Optional. rebuild() with reset: true calls it one time, before the first event.
     * Erase the data of this consumer for the event store instance of scope.store.
     */
    reset?(scope: { store: string }): void | Promise<void>;
}

export interface SetupDurableEventsOptions {
    /** A Vite glob object of the event files, or a function that imports the event file of a name. */
    events: Record<string, unknown> | ((name: string) => Promise<unknown>);
    /** An array of consumer classes, or a Vite glob object of consumer files. */
    consumers?: Record<string, unknown> | ReadonlyArray<new () => EventConsumer>;
    /** Name of the Durable Object binding of the event store. */
    binding?: string;
    /** The default event store instance: of the aggregate classes without storeName, of replay(), redeliver(), rebuild(), listBehind(), skip() and stats(). The default is 'global'. */
    store?: string;
    locationHint?: string;
    jurisdiction?: string;
}

/** Sets the events, the consumers, and the event store binding. Call it before you use an aggregate. */
export function setupDurableEvents(options: SetupDurableEventsOptions): void;

export interface ReplayOptions {
    /** Consumer classes to run. The default is all consumers that do not have static replay = false. */
    consumers?: ReadonlyArray<new () => EventConsumer>;
    /** The name of the event store instance. The default is the store of setupDurableEvents(). */
    store?: string;
    binding?: string;
    /** Start after this sequence number. */
    after?: number;
    /** The last sequence number, included. */
    until?: number;
    /** The maximum number of events. */
    limit?: number;
    /** Only the events of these classes. Each class also matches its former names. */
    types?: ReadonlyArray<abstract new (...args: never[]) => object>;
    /** Only the events of this aggregate. */
    aggregateUlid?: string;
    /** Only the events with createdAt at or after this time. createdAt is the time of recordThat(). */
    createdFrom?: Date | string;
    /** Only the events with createdAt before this time. */
    createdBefore?: Date | string;
}

export interface ReplayResult {
    /** The last sequence number that replay() examined, for the next call with `after`. */
    lastSequence: number;
    /** The number of events that the consumers got. */
    events: number;
    /** true: no event is left after lastSequence. false: call replay() again with after: lastSequence. */
    done: boolean;
}

/** Gives the stored events of one event store instance to consumers again, in the order of storage. */
export function replay(options?: ReplayOptions): Promise<ReplayResult>;

export interface RedeliverOptions {
    /** The name of the event store instance. The default is the store of setupDurableEvents(). */
    store?: string;
    binding?: string;
    /** The maximum number of stopped deliveries, and the maximum number of catch-ups. */
    limit?: number;
    /** Only the catch-ups of these consumers, at once, without the wait after a failure. */
    consumers?: ReadonlyArray<new () => EventConsumer>;
}

export interface RedeliverResult {
    /** The number of deliveries and catch-ups without an error. */
    aggregates: number;
    events: number;
    /** consumer is null for a stopped delivery, else the consumer of the failed catch-up. */
    errors: Array<{ aggregateUlid: string; consumer: string | null; error: unknown }>;
}

export interface ListBehindOptions {
    store?: string;
    binding?: string;
    /** Only the rows of this consumer: a class, or a name. */
    consumer?: (new () => EventConsumer) | string;
    /** The maximum number of rows. The default is 50. */
    limit?: number;
    /** The next value of the earlier call. */
    after?: string | null;
}

/** A consumer that is behind for one aggregate, or a stopped delivery (consumer null). No payload. */
export interface BehindRow {
    consumer: string | null;
    aggregateUlid: string;
    aggregateType: string | null;
    /** The consumer has the events up to this version. */
    position: number;
    /** position + 1: the event that failed. */
    failedVersion: number;
    eventUlid: string | null;
    type: string | null;
    sequence: number | null;
    /** The number of failures at the same event. null for a stopped delivery. */
    attempts: number | null;
    /** The time of the next catch-up. null for a stopped delivery. */
    retryAt: string | null;
    since: string | null;
    failedAt: string | null;
    error: { name: string; message: string } | null;
}

/** Lists the consumers that are behind, and the stopped deliveries. */
export function listBehind(options?: ListBehindOptions): Promise<{ rows: BehindRow[]; next: string | null }>;

export interface SkipOptions {
    store?: string;
    binding?: string;
    /** The consumer that is behind: a class, or a name. Without it, skip() moves the cursor of a stopped delivery. */
    consumer?: (new () => EventConsumer) | string;
    aggregateUlid: string;
    /** The failed version: position + 1. */
    version: number;
}

/** Skips exactly one event for one consumer, or for all consumers of a stopped delivery. */
export function skip(options: SkipOptions): Promise<{ skipped: boolean; position: number | null; busy?: true }>;

export interface RebuildOptions {
    /** A consumer class of setupDurableEvents(). */
    consumer: new () => EventConsumer;
    /** true: start the rebuild. The live deliveries of this instance leave the consumer out from now on. */
    start?: boolean;
    /** true: call reset() of the consumer before the first event. Only together with start: true. */
    reset?: boolean;
    /** The sequence of the failed event (ConsumerError.sequence): skip this event and continue. */
    skip?: number;
    /** The maximum number of events for this call. The default is 500. */
    limit?: number;
    store?: string;
    binding?: string;
}

export interface RebuildResult {
    /** true: the rebuild is complete, and the consumer gets live events again. */
    done: boolean;
    events: number;
    /** The sequence number of the last event that the consumer got. */
    lastSequence: number;
    /** The wait after the start is not over. */
    waiting?: true;
    /** Another call runs the rebuild now. */
    busy?: true;
}

/** Makes the read model of one consumer again, while its live deliveries wait. Call it again until done is true. */
export function rebuild(options: RebuildOptions): Promise<RebuildResult>;

/** Delivers the events that not all consumers got, for the aggregates of one event store instance. */
export function redeliver(options?: RedeliverOptions): Promise<RedeliverResult>;

export interface StatsOptions {
    /** The name of the event store instance. The default is the store of setupDurableEvents(). */
    store?: string;
    binding?: string;
}

export interface Stats {
    /** The size of the database in bytes. */
    databaseSize: number;
    /** The sequence number of the last stored event. */
    lastSequence: number;
    /** The number of aggregates with a delivery that is not complete. This includes the deliveries that run now. */
    pendingDeliveries: number;
    /**
     * The number of deliveries that wait without an active lease: each consumer failed, an event cannot load, or the Worker stopped.
     * redeliver() takes them. A healthy instance shows 0, also when it is busy.
     */
    stoppedDeliveries: number;
    /** The number of consumers that are behind, counted once for each aggregate. */
    behind: number;
    /** The time of the oldest first failure of a consumer that is behind, or null. */
    oldestBehindSince: string | null;
    /** The consumers that a rebuild pauses. */
    rebuilding: string[];
}

/** Returns the values for monitoring of one event store instance. */
export function stats(options?: StatsOptions): Promise<Stats>;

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
    cause: { name: string; message: string; stack?: string } | string;
    failures: Array<{
        consumer: string;
        event: EventSummary | null;
        cause: { name: string; message: string; stack?: string } | string;
    }>;
    undelivered: EventSummary[];
    resumeAfter?: number;
    sequence?: number;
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
        sequence?: number;
    });
    readonly code: 'CONSUMER_FAILED';
    /** The class name of the consumer that stopped the delivery, or else of the first consumer that failed. */
    readonly consumer: string;
    readonly aggregateUlid: string | undefined;
    /** The events whose delivery is not complete, without payloads. The next save() or redeliver() delivers them. */
    undelivered: EventSummary[];
    /** For replay(): all consumers have the events up to this sequence number. For rebuild(): the committed position. */
    resumeAfter?: number;
    /** For replay() and rebuild(): the sequence number of the failed event. rebuild({ skip }) accepts it. */
    sequence?: number;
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
    schemaVersion: number;
    /** JSON text. */
    payload: string;
    /** JSON text of meta.custom, or null if there is none. */
    metadata: string | null;
    createdAt: string;
}

/** The filter of readAll(). types has the stored event names. The times are toISOString() strings. */
export interface ReadAllFilter {
    types?: string[];
    aggregateUlid?: string;
    until?: number;
    createdFrom?: string;
    createdBefore?: string;
}

/** The consumers that are behind for an aggregate, and the ones whose catch-up can start now. */
export interface BehindLists {
    behind: string[];
    due: string[];
}

/** The report of ack(): the consumers that failed in the batch, and the error of a stopped delivery. */
export interface AckReport {
    behind?: Array<{ consumer: string; position: number; error?: { name: string; message: string } }>;
    error?: { name: string; message: string };
}

export type AppendResult =
    | ({ stored: true; lastVersion: number; delivery?: { delivered: number } | null } & Partial<BehindLists>)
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
    ack(aggregateUlid: string, token: string, deliveredVersion: number, release?: boolean, report?: AckReport): BehindLists & {
        owned: boolean;
        rows: StoredEvent[];
    };

    /**
     * Takes the delivery lease of an aggregate for redeliver(), if the aggregate has events to deliver.
     * With aggregateTypes, a stored aggregate type that is not in the list gives mismatch, and nothing changes.
     */
    claim(aggregateUlid: string, token: string, aggregateTypes?: string[]): BehindLists & {
        claimed: boolean;
        busy?: true;
        mismatch?: string;
        delivered?: number;
        rows: StoredEvent[];
    };

    /** Takes the lease of one consumer that is behind, for its catch-up. Returns the events up to the delivery cursor. */
    claimBehind(aggregateUlid: string, consumer: string, token: string, force?: boolean, aggregateTypes?: string[]): {
        claimed: boolean;
        mismatch?: string;
        finished?: true;
        busy?: true;
        waiting?: true;
        retryAt?: number;
        position?: number;
        rows: StoredEvent[];
    };

    /** Records the progress of a catch-up. With an error, the lease is free and the retry time moves. */
    ackBehind(aggregateUlid: string, consumer: string, token: string, position: number, error?: { name: string; message: string }): {
        owned: boolean;
        finished?: true;
        rows: StoredEvent[];
    };

    /** Returns the consumers that are behind and can start a catch-up now. */
    dueBehind(limit: number, consumers: string[], force?: boolean): Array<{ aggregateUlid: string; aggregateType: string; consumer: string }>;

    /** Returns one page of the consumers that are behind, and of the stopped deliveries. */
    listBehind(consumer?: string | null, limit?: number, after?: [string, string] | null): { rows: BehindRow[]; next: [string, string] | null };

    /** Skips one event for a consumer that is behind, or for a stopped delivery (consumer null). */
    skip(aggregateUlid: string, version: number, consumer?: string | null): { skipped: boolean; position: number | null; busy?: true; next?: false };

    /** Starts the rebuild of a consumer: the live deliveries leave it out from now on. */
    startRebuild(consumer: string, reset?: boolean): { started: boolean; phase: 'pausing' | 'running'; position: number; readyAt?: number };

    /** Takes the lease of a rebuild. Returns the next page in phase 'running'. */
    rebuildClaim(consumer: string, token: string, limit?: number): {
        claimed: boolean;
        missing?: true;
        busy?: true;
        waiting?: true;
        readyAt?: number;
        phase?: 'pausing' | 'running';
        reset?: boolean;
        finished?: true;
        position?: number;
        rows: StoredEventWithSequence[];
        /** The aggregates for which the caller must call forget() of the consumer again. */
        pendingForget?: Array<{ aggregateUlid: string; aggregateType: string }>;
    };

    /** Records the progress of a rebuild after the consumer handled a page, and returns the next page. */
    rebuildAck(consumer: string, token: string, report: {
        position: number;
        /** The aggregates of the page. */
        ulids?: string[];
        /** The aggregates of pendingForget for which the caller called forget() again. */
        forgotDone?: string[];
        failure?: { sequence: number; error: { name: string; message: string } };
        release?: boolean;
        limit?: number;
    }): {
        owned: boolean;
        /** There is no rebuild of this consumer, for example after a retry of the last report. */
        missing?: true;
        finished?: true;
        position?: number;
        rows: StoredEventWithSequence[];
        pendingForget: Array<{ aggregateUlid: string; aggregateType: string }>;
    };

    /** Skips the failed event of a rebuild. */
    rebuildSkip(consumer: string, sequence: number): { skipped: boolean; failedSequence?: number | null };

    /** Returns the aggregates that have events to deliver and no active delivery. The oldest first. */
    undelivered(limit?: number): Array<{ aggregateUlid: string; aggregateType: string }>;

    /**
     * Returns one page of all events of this instance after a sequence number, in the order of storage.
     * With a filter, the next call starts after scannedTo.
     */
    readAll(afterSequence?: number, limit?: number, filter?: ReadAllFilter): {
        rows: StoredEventWithSequence[];
        complete: boolean;
        scannedTo: number;
        /** The consumers that a rebuild pauses. */
        rebuilding: string[];
    };

    /**
     * Erases the payloads and the metadata of all events of an aggregate. The versions stay.
     * activeLeases are the tokens of the delivery and the catch-ups that run now. They stop at their next report.
     */
    forget(aggregateUlid: string, aggregateTypes?: string[]):
        | { forgotten: true; events: number; activeLeases: string[] }
        | { forgotten: false; aggregateType: string };

    /** Returns the tokens of the delivery and of the catch-ups that run now for a forgotten aggregate. */
    activeLeases(aggregateUlid: string): string[];

    /** Returns the size of the database in bytes, the last sequence number, and the aggregates with events to deliver. */
    stats(): Stats;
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
