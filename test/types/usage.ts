import {
    AggregateRoot,
    ConcurrencyError,
    ConsumerError,
    DurableEventsError,
    EventConsumer,
    EventStore,
    configure,
    isUlid,
    redeliver,
    listBehind,
    rebuild,
    replay,
    skip,
    stats,
    ulid,
} from '../../src/index.js';
import type { Recorded, Stats } from '../../src/index.js';

class UserRegistered {
    constructor(public name: string) {}
}

class UserRenamed {
    constructor(public name: string) {}
}

class UserAggregateRoot extends AggregateRoot {
    static storeName = null;
    static formerNames = ['Old'];
    static binding = 'X';

    name = '';

    register(name: string) {
        return this.recordThat(new UserRegistered(name));
    }

    rename(name: string) {
        return this.recordThat(new UserRenamed(name));
    }

    applyEvents(event: Recorded): void {
        switch (event.constructor) {
            case UserRegistered:
            case UserRenamed:
                this.name = (event as Recorded<UserRegistered>).name;
                break;
        }
    }
}

class NamedStoreAggregate extends AggregateRoot {
    static storeName = 'shared';
}

class ProfileProjection extends EventConsumer {
    static replay = false;

    handle(event: Recorded): void {
        console.log(event.meta.type, event.meta.version);
    }

    async forget(aggregateUlid: string, aggregateType: string): Promise<void> {
        console.log(aggregateUlid, aggregateType);
    }
}

class BatchProjection extends EventConsumer {
    async handleAll(events: readonly Recorded[]): Promise<void> {
        for (const event of events) {
            console.log(event.meta.eventUlid);
        }
    }
}

export class Store extends EventStore {}

configure({ events: {}, consumers: [ProfileProjection, BatchProjection], binding: 'EVENT_STORE', store: 'main' });
configure({ events: (name: string) => import(`./${name}.js`), consumers: {}, locationHint: 'weur', jurisdiction: 'eu' });

// @ts-expect-error unknown option
configure({ events: {}, unknown: true });

export async function run(id: string): Promise<void> {
    const user: UserAggregateRoot = await UserAggregateRoot.load(id);
    const saved: UserAggregateRoot = await user.rename('Ada').save();
    const started: UserAggregateRoot = UserAggregateRoot.store('t').start();
    const loaded: UserAggregateRoot = await UserAggregateRoot.store('t').load(id);
    const fresh: UserAggregateRoot = UserAggregateRoot.start(ulid());
    const history: UserAggregateRoot = UserAggregateRoot.fromHistory(id, [new UserRegistered('Ada')]);
    const shared: NamedStoreAggregate = await NamedStoreAggregate.load(id);

    const version: number = saved.version + started.version + loaded.version + fresh.version + shared.version;
    const unsaved: readonly Recorded[] = history.unsavedEvents;
    const erased: number = await UserAggregateRoot.forget(id);
    const delivered: number = await UserAggregateRoot.redeliver(id);
    const replayed = await replay({ consumers: [BatchProjection], after: 0, limit: 10 });
    const filtered = await replay({
        types: [UserRegistered],
        aggregateUlid: id,
        until: 100,
        createdFrom: new Date('2026-11-01T00:00:00Z'),
        createdBefore: '2026-11-02T00:00:00Z',
    });
    const redelivered = await redeliver({ store: 'global', limit: 5 });
    const { databaseSize, pendingDeliveries, behind }: Stats = await stats({ store: 'global' });
    const caughtUp = await redeliver({ consumers: [ProfileProjection], limit: 10 });
    const failedConsumer: string | null = caughtUp.errors[0]?.consumer ?? null;
    const { rows, next } = await listBehind({ consumer: ProfileProjection, limit: 10, after: null });
    const skipped: boolean = (await skip({ consumer: 'ProfileProjection', aggregateUlid: id, version: rows[0]?.failedVersion ?? 1 })).skipped;
    const rebuilt = await rebuild({ consumer: ProfileProjection, start: true, reset: false, limit: 500 });
    const rebuildDone: boolean = rebuilt.done;
    const done: boolean = filtered.done;

    console.log(version, unsaved, erased, delivered, replayed.lastSequence, replayed.events, done, redelivered.errors, isUlid(id), databaseSize, pendingDeliveries, behind, failedConsumer, next, skipped, rebuildDone);

    // @ts-expect-error a ULID is a string
    await UserAggregateRoot.load(42);

    // @ts-expect-error an event is an object
    user.recordThat('text');
}

export async function handle(id: string): Promise<void> {
    try {
        await (await UserAggregateRoot.load(id)).register('Ada').save();
    } catch (error) {
        if (error instanceof ConcurrencyError) {
            const actual: number = error.actualVersion;
            console.log(actual, error.expectedVersion, error.storedEvents);
        } else if (error instanceof ConsumerError) {
            console.log(error.consumer, error.toJSON().undelivered);
        } else if (error instanceof DurableEventsError && error.code === 'USAGE') {
            console.log(error.message);
        }
    }
}

export function checkTypes(value: string): void {
    // isUlid() is not a type guard: a string that is not a ULID stays a string.
    if (!isUlid(value)) {
        const length: number = value.length;
        console.log(length);
    }

    const error = new ConsumerError({ consumer: 'UserProjection', cause: new Error('down') });
    const versions: number[] = error.undelivered.map((meta) => meta.version);
    const logged: string[] = error.toJSON().undelivered.map((meta) => meta.eventUlid);
    const conflict = new ConcurrencyError({ aggregateType: 'UserAggregateRoot', aggregateUlid: value, expectedVersion: 1, actualVersion: 2 });

    console.log(versions, logged, conflict.code === 'CONCURRENCY');
}
