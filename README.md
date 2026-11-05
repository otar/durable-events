# durable-events

Simple event sourcing for Cloudflare Workers. A SQLite-backed Durable Object is the event store.

- Events are plain classes with a payload.
- Aggregate roots have ULID identifiers.
- After `save()` stores the events, it delivers them to the consumers (projectors and reactors) in the same request. There are no queues.
- The consumers get the events of each aggregate in version order, at least one time. If a consumer fails, the other consumers continue, and the failed consumer catches up later.
- One event store for all aggregates, or one event store for each name that your code gives.

This README is the reference. [CHANGELOG.md](CHANGELOG.md) lists the changes of each version. The design decisions and their history are in [docs/syntax-plan.md](docs/syntax-plan.md).

## Install

```bash
npm install github:otar/durable-events#v0.3.0
```

The repository is private. Thus git needs credentials for GitHub, for example an SSH key. With an SSH key, you can also give the SSH URL:

```bash
npm install git+ssh://git@github.com/otar/durable-events.git#v0.3.0
```

Then install the build tools:

```bash
npm install -D vite @cloudflare/vite-plugin wrangler
```

Requirements: SQLite-backed Durable Objects, and a Workers runtime with `getByName()` and the `waitUntil` import of `cloudflare:workers` (August 2025 or later). The library is tested with wrangler 4.156.2 and the compatibility dates 2026-04-01 to 2026-11-01. The package includes TypeScript declarations.

Your `package.json` must have `"type": "module"`. Vite finds the event and consumer files, thus you keep no lists. For a project without Vite, see [Without Vite](#without-vite).

## Quick start

After [Install](#install), a new project needs three files. The Worker entry, `src/index.js`, calls `setupDurableEvents()` and exports the `EventStore` class.

`wrangler.jsonc`:

```jsonc
{
    "name": "my-app",
    "main": "src/index.js",
    "compatibility_date": "2026-11-01",
    "durable_objects": {
        "bindings": [{ "name": "EVENT_STORE", "class_name": "EventStore" }]
    },
    "migrations": [{ "tag": "v1", "new_sqlite_classes": ["EventStore"] }]
}
```

`vite.config.js`:

```js
import { cloudflare } from '@cloudflare/vite-plugin';
import { defineConfig } from 'vite';

export default defineConfig({
    plugins: [cloudflare()],
    build: {
        // The class names are the event names in the event store.
        // This option keeps them, also if you minify.
        rolldownOptions: { output: { keepNames: true } },
    },
});
```

`src/index.js`:

```js
import { setupDurableEvents } from 'durable-events';

setupDurableEvents({
    events: import.meta.glob('./events/*.js', { eager: true, import: 'default' }),
    consumers: import.meta.glob('./consumers/*.js', { eager: true, import: 'default' }),
});

// The Durable Object class of the event store.
export { EventStore } from 'durable-events';

export default {
    async fetch(request) {
        // Your request handler, as in Use.
        return new Response('OK');
    },
};
```

Then do these steps:

1. Add the event classes to `src/events/` (see [Events](#events)).
2. Add the aggregate classes to `src/aggregates/` (see [Aggregates](#aggregates)).
3. If you need consumers, add the consumer classes to `src/consumers/` (see [Consumers](#consumers)). Without this folder, there are no consumers.
4. If a consumer uses D1, add the D1 database to `wrangler.jsonc`, as in [Setup](#setup). The example consumer `UserProjection` uses D1.
5. Run `npx vite dev`.

A consumer that you add later does not get the earlier events. `replay()` gives these events to the consumer (see [Replay](#replay)).

Cloudflare needs three parts for a SQLite-backed Durable Object: the binding, the migration, and the export of the class from the Worker entry. The binding and the migration are in `wrangler.jsonc`. The Workers runtime gets the class from the exports of the Worker entry. Thus these parts are in your project, not in the library.

The other examples in this README put `setupDurableEvents()` in the file `src/event-sourcing.js`, and the Worker entry imports this file. In a project of this section, `src/index.js` calls `setupDurableEvents()`. Thus a test imports `src/index.js` in place of `src/event-sourcing.js` (see [Testing your aggregates](#testing-your-aggregates)).

## Setup

`wrangler.jsonc` (the D1 database is for the read model of the example):

```jsonc
{
    "name": "my-app",
    "main": "src/index.js",
    "compatibility_date": "2026-11-01",
    "durable_objects": {
        "bindings": [{ "name": "EVENT_STORE", "class_name": "EventStore" }]
    },
    "migrations": [{ "tag": "v1", "new_sqlite_classes": ["EventStore"] }],
    "d1_databases": [{ "binding": "DB", "database_name": "my-app", "database_id": "<id>" }]
}
```

`vite.config.js`:

```js
import { cloudflare } from '@cloudflare/vite-plugin';
import { defineConfig } from 'vite';

export default defineConfig({
    plugins: [cloudflare()],
    build: {
        // The class names are the event names in the event store.
        // This option keeps them, also if you minify.
        rolldownOptions: { output: { keepNames: true } },
    },
});
```

`src/event-sourcing.js`:

```js
import { setupDurableEvents } from 'durable-events';

setupDurableEvents({
    events: import.meta.glob('./events/*.js', { eager: true, import: 'default' }),
    consumers: import.meta.glob('./consumers/*.js', { eager: true, import: 'default' }),
});
```

The options of `setupDurableEvents()`:

| Option | Default | Description |
|---|---|---|
| `events` | (required) | A Vite glob object, or a function that imports the file of an event (see [Without Vite](#without-vite)). |
| `consumers` | `[]` | A Vite glob object, or an array of consumer classes. |
| `binding` | `'EVENT_STORE'` | The name of the Durable Object binding. |
| `store` | `'global'` | The default event store instance: of the aggregate classes without `storeName`, and of `replay()`, `redeliver()`, `rebuild()`, `listBehind()`, `skip()`, and `stats()` (see [Event store instances](#event-store-instances)). |
| `locationHint` | None | The location of new event store instances, for example `'weur'` (see [Event store instances](#event-store-instances)). |
| `jurisdiction` | None | The jurisdiction of the event store instances, for example `'eu'`. |

`setupDurableEvents()` throws an error for an unknown option, for example a typo. A second call replaces all options of the first call.

## Events

Each file in `src/events/` has one class as its default export. The class name must be the same as the file name.

```js
// src/events/UserCreated.js
export default class UserCreated {
    constructor(email) {
        this.email = email;
    }
}
```

```js
// src/events/UserMarkedActive.js
export default class UserMarkedActive {}
```

The payload of an event is the set of its own enumerable properties. Use only JSON values: strings, finite numbers, booleans, `null`, arrays, and plain objects. `undefined` is not a JSON value. For a date, use an ISO 8601 string.

`recordThat()` does not change your event object. The aggregate and the consumers get a frozen copy of the event, with the JSON values of the payload. `load()` gives the same values later. Thus:

- The event store does not keep private fields (`#name`). A getter that reads a private field throws an error on the copy.
- A property with a symbol key, or a property that is not enumerable, causes an error.
- The names `meta` and `constructor` are reserved. An event must not have own properties with these names.
- The library does not run the constructor for the copy or for a stored event.
- You can record an event object only one time. Make a new event object for each `recordThat()`.
- Make each event with `new` and its event class. An object with another object as its prototype causes an error, for example `Object.create(event)`.

The library adds a read-only `event.meta` to the copy:

| Property | Description |
|---|---|
| `eventUlid` | The ULID of the event. |
| `type` | The class name of the event. |
| `aggregateType` | The class name of the aggregate. |
| `aggregateUlid` | The ULID of the aggregate. |
| `store` | The name of the event store instance (see [Event store instances](#event-store-instances)). |
| `version` | The version of the aggregate after this event. The first event has version 1. |
| `createdAt` | The time of `recordThat()`, as an ISO 8601 string. |
| `custom` | The metadata of `withMetadata()` (see [Metadata](#metadata)). An empty object if the event has no metadata. |

## Secrets and personal data

Events are permanent. The event store keeps each event, and only `forget()` can erase a payload and its metadata.

- Never put secrets in an event, for example passwords, password hashes, or tokens. Keep them in a table that you can change, for example in D1.
- Put as little personal data in events as possible.

`forget(ulid)` erases the payloads and the metadata of all events of an aggregate. Then it calls `forget()` of each consumer, so that each consumer can erase its own data:

```js
const erased = await UserAggregateRoot.forget(userUlid);
```

`forget()` returns the number of erased events. After `forget()`:

- `load()` and `save()` of this ULID throw an error with the code `AGGREGATE_FORGOTTEN`.
- `replay()` and `rebuild()` do not give the events of the aggregate. The delivery and the catch-ups of its events stop, and its rows in the table `behind` go away.
- The event store keeps the other values of `event.meta`: the ULIDs, the types, the version, and the time.

If `forget()` of a consumer throws an error, the other consumers still run. Then `forget()` throws a `ConsumerError`, and the payloads are erased already. Repair the consumer. Then call `forget()` again.

A delivery or a catch-up of the aggregate can run at the same time as `forget()`. Then `forget()` stops it, so that no consumer gets an event of the aggregate after its own `forget()`:

- A delivery in the same isolate stops at once, also in a batch that it has in memory. This includes a consumer that calls `forget()` for the aggregate of its event.
- For a delivery or a catch-up in another request, `forget()` waits until it reports its batch. Then it stops. `forget()` waits for approximately 70 seconds at most, because a lease expires after 60 seconds.
- A page of `rebuild()` can write the data of the aggregate again after `forget()` of the consumer. This occurs when the page has the events of the aggregate in memory. Thus, after each page, `rebuild()` calls `forget()` of the consumer again for each aggregate of the page that `forget()` erased. The event store keeps this list until these calls succeed. In this call, `aggregateType` is the stored aggregate type, thus for a class with `formerNames` it can be a former name.

For personal data that must be in events, encrypt the data with a key for each person. Keep the keys in a table where you can delete a key, for example in D1. If you delete the key of a person, nobody can read the data of that person in the events (crypto-shredding).

Durable Objects can restore their storage to a time in the last 30 days (point-in-time recovery). Thus an erased payload stays in this history for 30 days.

## Change an event

The stored events do not change, except when `forget()` erases a payload. If the payload of an event class changes, add an upcaster to the class. The library runs the upcasters each time it reads a stored event: in `load()`, in a delivery, and in `replay()`. Thus `applyEvents()` and the consumers always get the current shape.

```js
// src/events/AddressChanged.js
export default class AddressChanged {
    // Each function changes a stored payload by one version.
    // Add new functions only at the end. Do not remove or reorder them.
    static upcasters = [
        // Version 1 to 2: a new property, with a value for the old events.
        (payload) => ({ country: 'GE', ...payload }),

        // Version 2 to 3: a renamed property.
        ({ street, ...payload }) => ({ line1: street, ...payload }),
    ];

    constructor(line1, city, country) {
        this.line1 = line1;
        this.city = city;
        this.country = country;
    }
}
```

Then change the aggregates and the consumers that use the event to the new shape.

The current version of an event class is the number of its upcasters plus 1. The event store keeps this version with each event, and the library runs only the missing steps. An upcaster must be sync, and it must return a plain object with JSON values.

Put `...payload` last. Then a value that the stored event has already wins. This keeps a step correct also for an event that has the new shape already, for example an event from before you added the upcaster.

`load()` does not run the constructor. Thus a default value in the constructor does not apply to old events. Use an upcaster.

If you rename an event class, add the old name to `formerNames`. The stored events with the old name then load as the renamed class:

```js
// src/events/UserRegistered.js (the old name was UserSignedUp)
export default class UserRegistered {
    static formerNames = ['UserSignedUp'];
}
```

Without Vite, also keep a file with the old name. It exports the renamed class:

```js
// src/events/UserSignedUp.js
export { default } from './UserRegistered.js';
```

An aggregate class also accepts `static formerNames`.

## Aggregates

```js
// src/aggregates/UserAggregateRoot.js
import { AggregateRoot } from 'durable-events';
import UserCreated from '../events/UserCreated.js';
import UserMarkedActive from '../events/UserMarkedActive.js';

export default class UserAggregateRoot extends AggregateRoot {
    email = null;
    active = false;

    create(email) {
        if (this.email !== null) {
            throw new Error('The user exists already.');
        }

        return this.recordThat(new UserCreated(email));
    }

    markActive() {
        if (this.email === null) {
            throw new Error('The user does not exist.');
        }

        return this.active ? this : this.recordThat(new UserMarkedActive());
    }

    // The only place that changes the state. It runs on record and on load.
    applyEvents(event) {
        switch (event.constructor) {
            case UserCreated:
                this.email = event.email;
                break;

            case UserMarkedActive:
                this.active = true;
                break;
        }
    }
}
```

ESLint (`no-undef`) finds a typo in a `case` label, because the labels are classes.

In TypeScript, a `switch` on `event.constructor` does not narrow the type of the event. Thus each case needs a cast. Use `switch (true)` with `instanceof` cases. Then each case has the type of its event class, without a cast (TypeScript 5.3 or later):

```ts
applyEvents(event: Recorded): void {
    switch (true) {
        case event instanceof UserCreated:
            this.email = event.email;
            break;

        case event instanceof UserMarkedActive:
            this.active = true;
            break;
    }
}
```

Members of an aggregate:

| Member | Description |
|---|---|
| `static load(ulid)` | Async. Loads all events and calls `applyEvents()` for each event. For an unknown ULID, it returns an empty aggregate. If the instance has events of another aggregate class with this ULID, it throws an error. |
| `static history(ulid, options?)` | Async. Returns the stored events of the aggregate as a frozen array (see [History](#history)). |
| `static start(ulid?)` | Returns a new, empty aggregate, without a call to the event store. Without a ULID, it makes a new ULID. If the ULID has events already, `save()` throws a `ConcurrencyError`. Use it for a new aggregate: it saves one call to the event store. |
| `static fromHistory(ulid, events)` | Returns an aggregate with the given events applied, without the event store: in a test, or for the state at an earlier version. The aggregate cannot save (see [Testing your aggregates](#testing-your-aggregates) and [History](#history)). |
| `static forget(ulid)` | Async. Erases the payloads of the aggregate, and calls `forget()` of each consumer (see [Secrets and personal data](#secrets-and-personal-data)). Returns the number of erased events. |
| `static redeliver(ulid)` | Async. Delivers the events of the aggregate that not all consumers got (see [Delivery](#delivery)). Returns the number of delivered events. |
| `static store(name)` | Returns an object with `load(ulid)`, `history(ulid, options?)`, `start(ulid?)`, `forget(ulid)`, and `redeliver(ulid)` for the event store instance with this name (see [Event store instances](#event-store-instances)). |
| `recordThat(event)` | Applies a frozen copy of the event, and adds the copy to the new events. Returns the aggregate. Call it in a command, not in `applyEvents()`. |
| `withMetadata(metadata)` | Adds metadata to each later event of this object (see [Metadata](#metadata)). Returns the aggregate. |
| `save()` | Async. Stores the new events, then delivers them to the consumers. Returns the aggregate. |
| `ulid` | The ULID of the aggregate. |
| `version` | The version of the last applied event, saved or not. `0` means that the aggregate has no events, for example to return 404. |
| `unsavedEvents` | A frozen array of the new events that `save()` did not store yet. |
| `applyEvents(event)` | You write this method. It changes the state for one event. It must be sync. |
| `static storeName` | The name of one event store instance for all aggregates of the class. Without it, the class uses the `store` of `setupDurableEvents()`. `null`: each call needs `store(name)`. |
| `static binding` | The name of the Durable Object binding, if this class uses another binding. The binding needs its own class, for example `export class OrderEventStore extends EventStore {}`, with its own migration. |
| `static formerNames` | Earlier names of the class (see [Change an event](#change-an-event)). |

The library uses the names `ulid`, `version`, `unsavedEvents`, `recordThat`, `save`, and `withMetadata`. A field of an aggregate must not have one of these names. Else `load()` and `start()` throw an error.

Rules for an aggregate:

- Make an aggregate with `load()` or `start()`, not with `new`. The library calls `new` without arguments. Thus the constructor of an aggregate must not need arguments.
- Only `applyEvents()` changes the state. `recordThat()` calls `applyEvents()` at once. Thus the next command in a chain sees the new state.
- If `applyEvents()` throws an error in `recordThat()`, the state of the object is not correct. Then `recordThat()` and `save()` of this object throw an error. Load the aggregate again.
- Wait for `save()` before you call `save()` again on the same object.

## Metadata

Metadata is data about a command, not about the domain. Examples are the user that started the command and the ID of the request. `withMetadata()` adds metadata to each later event of the aggregate object:

```js
const order = await OrderAggregateRoot.load(orderUlid);

await order
    .withMetadata({ actorUlid: session.userUlid, requestId: request.headers.get('cf-ray') })
    .place(items)
    .save();
```

`applyEvents()`, the consumers, `load()`, `history()`, and `replay()` get the metadata in `event.meta.custom`:

```js
// In a consumer
async handle(event) {
    const { actorUlid = null } = event.meta.custom;
    // ...
}
```

Rules for metadata:

- The metadata is a plain object with JSON values, the same as a payload.
- `withMetadata()` copies the object. A second call adds its keys. A key replaces the same key of an earlier call.
- The metadata stays on the aggregate object for all later commands, also after `save()`.
- Call `withMetadata()` before a command or in a command. In `applyEvents()`, it throws an error, the same as `recordThat()`.
- Put domain data in the payload, for example the user that approves an order. Use metadata for audits and for tracing.
- The payload and the metadata of one event must be 1,900,000 bytes or less together.
- `forget()` erases the metadata with the payload (see [Secrets and personal data](#secrets-and-personal-data)).
- `ConsumerError.toJSON()` does not include the metadata. The upcasters do not change it.
- An event without metadata has an empty object in `event.meta.custom`.

A reactor can give the metadata of its event to the new events, with the ULID of its event as the cause:

```js
// src/consumers/50-ReserveStock.js
import { EventConsumer } from 'durable-events';
import OrderPlaced from '../events/OrderPlaced.js';
import StockAggregateRoot from '../aggregates/StockAggregateRoot.js';

export default class ReserveStock extends EventConsumer {
    async handle(event) {
        if (event instanceof OrderPlaced) {
            // The instance of the order, for example the instance of a tenant (see Event store instances).
            const stock = await StockAggregateRoot.store(event.meta.store).load(event.productUlid);

            // reserve() records nothing for an order that has a reservation already.
            // Thus a second delivery of the event changes nothing.
            await stock
                .withMetadata({ ...event.meta.custom, causationUlid: event.meta.eventUlid })
                .reserve(event.meta.aggregateUlid, event.quantity)
                .save();
        }
    }
}
```

## History

`history(ulid)` returns the stored events of one aggregate, for example for an audit page:

```js
const events = await OrderAggregateRoot.history(orderUlid);

const changes = events.map((event) => ({
    version: event.meta.version,
    type: event.meta.type,
    at: event.meta.createdAt,
    by: event.meta.custom.actorUlid ?? null,
}));
```

The options of `history()`:

| Option | Default | Description |
|---|---|---|
| `after` | `0` | `history()` gives only the events after this version. |
| `until` | The last version | `history()` gives only the events up to this version. |

- The result is a frozen array, in version order. The events are the same as the events that `load()` gives to `applyEvents()`: frozen, with `meta`, and after the upcasters.
- For an unknown ULID, `history()` returns an empty array.
- For a forgotten aggregate, `history()` throws an error with the code `AGGREGATE_FORGOTTEN`. For the ULID of an aggregate of another class, it throws an error with the code `AGGREGATE_TYPE_MISMATCH`.
- `history()` keeps all the events in memory, the same as `load()`. For a large aggregate, give `after` and `until`.

For the state at an earlier version, give the events to `fromHistory()`:

```js
const before = OrderAggregateRoot.fromHistory(orderUlid, await OrderAggregateRoot.history(orderUlid, { until: 6 }));
```

This aggregate cannot save. Give all events from version 1, because `fromHistory()` gives the events the versions 1, 2, and more.

## Consumers

Each file in `src/consumers/` has one class that extends `EventConsumer`. The file name does not need to be the class name. `setupDurableEvents()` makes one instance of each consumer. Thus a consumer must not keep the state of a request.

Each consumer gets the new events of all aggregates. If `handle()` has no `case` for an event, the consumer ignores the event.

```js
// src/consumers/10-UserProjection.js
import { env } from 'cloudflare:workers';
import { EventConsumer } from 'durable-events';
import UserCreated from '../events/UserCreated.js';
import UserMarkedActive from '../events/UserMarkedActive.js';

export default class UserProjection extends EventConsumer {
    async handle(event) {
        const { aggregateUlid, version } = event.meta;

        // The version guard: the same event again, or an older event, changes nothing.
        switch (event.constructor) {
            case UserCreated:
                await env.DB
                    .prepare(`INSERT INTO users (ulid, email, active, version) VALUES (?, ?, 0, ?)
                        ON CONFLICT (ulid) DO UPDATE SET email = excluded.email, version = excluded.version
                        WHERE excluded.version > users.version`)
                    .bind(aggregateUlid, event.email, version)
                    .run();
                break;

            case UserMarkedActive:
                await env.DB
                    .prepare('UPDATE users SET active = 1, version = ? WHERE ulid = ? AND version < ?')
                    .bind(version, aggregateUlid, version)
                    .run();
                break;
        }
    }

    // forget() of an aggregate calls this method, for each aggregate type.
    async forget(aggregateUlid, aggregateType) {
        // Two aggregates of different classes can have the same ULID (see Retries and duplicates).
        if (aggregateType !== 'UserAggregateRoot') {
            return;
        }

        await env.DB.prepare('DELETE FROM users WHERE ulid = ?').bind(aggregateUlid).run();
    }
}
```

This consumer needs the `users` table in D1:

```bash
npx wrangler d1 execute DB --local --command "CREATE TABLE users (ulid TEXT PRIMARY KEY, email TEXT NOT NULL, active INTEGER NOT NULL, version INTEGER NOT NULL)"
```

The library can give an event to a consumer more than one time. After a long delivery, a consumer can also get an older event after a newer event (see [Delivery](#delivery)). Thus a consumer must be safe to run again, and it must not depend on the order of the calls. The `version` column does this for `UserProjection`: an event that is not newer than the row changes nothing.

Members of a consumer:

| Member | Description |
|---|---|
| `handle(event)` | Gets one event. It can be sync or async. The library waits for it before the next call. |
| `handleAll(events)` | Optional. Gets all events of a batch in one call, as a frozen array. Then the library does not call `handle()`. Use it for a batch write, for example `env.DB.batch()`. If the call throws an error, the library gives the same events again, one event for each call, to find the failed event. This search makes up to one more call for each event, and its time counts toward the 60 seconds of one batch. If each call with one event succeeds, there is no error. Thus make sure that `handleAll()` also works for a full batch. |
| `forget(aggregateUlid, aggregateType)` | `forget()` of an aggregate calls this method. Erase the data of the aggregate here. `aggregateType` is the class name. In a call from `rebuild()`, it is the stored aggregate type, which can be a former name. |
| `reset({ store })` | Optional. `rebuild()` with `reset: true` calls this method one time, before the first event. Erase the data of this consumer for the instance `store` here (see [Rebuild](#rebuild)). |
| `static replay` | `false`: `replay()` does not run this consumer, for example a consumer that sends emails. The default is `true`. |

The library delivers in consumer-major order. The first consumer gets all events of a batch, then the next consumer gets them. A batch is the new events of one `save()`, or one page of stored events. A page has 100 events at most.

The order of the consumers:

- For an array, the order of the array.
- For a Vite glob, the order of the file paths. `setupDurableEvents()` sorts the paths by character code: digits before capital letters, capital letters before small letters, and `10` before `2`.

Thus start the file name of each consumer with a number, for example `10-UserProjection.js` and `90-WelcomeEmail.js`. Give all numbers the same count of digits.

The consumers do not depend on each other. If a consumer fails, the later consumers still get the batch (see [After a consumer error](#after-a-consumer-error)). Thus a consumer with a side effect, for example an email, must not read a read model that an earlier consumer writes. Use the payload of the event.

Each consumer needs its own class name. The event store keeps the position of a failed consumer by its class name. If you rename or remove a consumer that is behind, its rows stay in the event store. `redeliver()` ignores them, but `listBehind()` and `stats()` still show them. A renamed consumer starts at the delivery cursor, without the missing events of its old name. To remove an old row, call `skip()` with the old name until the row is gone, or ignore the rows.

Finish each rebuild before you rename or remove its consumer. A rebuild that runs keeps a row with the class name, and the live deliveries leave out each consumer with this name. `rebuild()` accepts only a class of `setupDurableEvents()`. To end such a rebuild, add a consumer class with the old name to `setupDurableEvents()` again. Call `rebuild()` with this class until `done` is `true`. Then remove the class.

```js
// src/consumers/90-WelcomeEmail.js
import { EventConsumer } from 'durable-events';
import UserCreated from '../events/UserCreated.js';
import { sendEmail } from '../email.js';

export default class WelcomeEmail extends EventConsumer {
    // replay() must not send the emails again.
    static replay = false;

    async handle(event) {
        if (event instanceof UserCreated) {
            // The library can give the event again. With the event ULID, the email service sends one email only.
            await sendEmail({ to: event.email, template: 'welcome', idempotencyKey: event.meta.eventUlid });
        }
    }
}
```

`sendEmail()` is your own code.

### Slow work in a queue

A consumer runs in the request of `save()`. Slow work, for example a call to another system, makes each command slow. Send such work to a Cloudflare Queue. Then a queue consumer does the work later, outside the request.

`wrangler.jsonc`:

```jsonc
{
    "queues": {
        "producers": [{ "binding": "ORDER_QUEUE", "queue": "my-app-orders" }],
        "consumers": [{ "queue": "my-app-orders", "max_retries": 10, "retry_delay": 60, "dead_letter_queue": "my-app-orders-failed" }]
    }
}
```

The consumer sends only the IDs of each event to the queue:

```js
// src/consumers/90-ForwardOrders.js
import { env } from 'cloudflare:workers';
import { EventConsumer } from 'durable-events';
import OrderPlaced from '../events/OrderPlaced.js';

export default class ForwardOrders extends EventConsumer {
    // replay() and rebuild() must not send the events again.
    static replay = false;

    async handleAll(events) {
        const messages = events
            .filter((event) => event instanceof OrderPlaced)
            .map(({ meta }) => ({ body: { eventUlid: meta.eventUlid, store: meta.store, aggregateUlid: meta.aggregateUlid, version: meta.version } }));

        // sendBatch() accepts 100 messages at most.
        for (let index = 0; index < messages.length; index += 100) {
            await env.ORDER_QUEUE.sendBatch(messages.slice(index, index + 100));
        }
    }
}
```

The queue consumer reads each event with `history()`:

```js
// src/index.js
import './event-sourcing.js';
import OrderAggregateRoot from './aggregates/OrderAggregateRoot.js';
import { notifyWarehouse } from './warehouse.js';

export default {
    // fetch() and scheduled() as in Use and in Redeliver.

    async queue(batch) {
        for (const message of batch.messages) {
            const { eventUlid, store, aggregateUlid, version } = message.body;

            try {
                const [event] = await OrderAggregateRoot.store(store).history(aggregateUlid, { after: version - 1, until: version });

                // The idempotency key stops a second call for the same event.
                if (event) {
                    await notifyWarehouse(event, { idempotencyKey: eventUlid });
                }

                message.ack();
            } catch (error) {
                // forget() erased the order. There is nothing to send.
                if (error.code === 'AGGREGATE_FORGOTTEN') {
                    message.ack();
                } else {
                    message.retry();
                }
            }
        }
    },
};
```

`notifyWarehouse()` is your own code. Rules for this recipe:

- Send only IDs, not the payload. One queue message can have 128 KB at most, but a payload can have 1,900,000 bytes. Also, the queue then keeps no personal data after `forget()`.
- The queue gives a message at least once, and the library also gives an event at least once. Thus the slow work needs an idempotency key, for example `eventUlid`.
- If the queue fails, `ForwardOrders` is behind, and it catches up later. The other consumers continue. If `ForwardOrders` is the only consumer, the delivery stops, and `redeliver()` tries it again.
- After `max_retries` tries, Cloudflare moves the message to the dead letter queue. Without a dead letter queue, Cloudflare deletes the message, and the library does not send the event again. Thus give each queue a dead letter queue, and examine its messages.

## Use

```js
// src/index.js
import './event-sourcing.js';
import { ConsumerError } from 'durable-events';
import UserAggregateRoot from './aggregates/UserAggregateRoot.js';

export { EventStore } from 'durable-events';

export default {
    async fetch(request) {
        const { email } = await request.json();

        // A new aggregate: start() makes a new ULID, without a call to the event store.
        const user = UserAggregateRoot.start();

        try {
            await user.create(email).markActive().save();
        } catch (error) {
            if (error instanceof ConsumerError) {
                // The events are stored, but not all consumers got them. toJSON() has no payloads.
                console.error(error.toJSON());
                return Response.json({ ulid: user.ulid }, { status: 202 });
            }

            if (error.code === 'PAYLOAD_TOO_LARGE') {
                return new Response('The request is too large.', { status: 413 });
            }

            throw error;
        }

        return Response.json({ ulid: user.ulid }, { status: 201 });
    },
};
```

A command for an aggregate that exists:

```js
// src/activate.js
import { ConcurrencyError, ConsumerError, isUlid } from 'durable-events';
import UserAggregateRoot from './aggregates/UserAggregateRoot.js';

export async function activate(userUlid) {
    // A ULID from a request can be wrong. load() throws an error for a ULID that is not valid.
    if (!isUlid(userUlid)) {
        return new Response('Not found', { status: 404 });
    }

    try {
        const user = await UserAggregateRoot.load(userUlid);

        // Version 0: the event store has no events for this ULID.
        if (user.version === 0) {
            return new Response('Not found', { status: 404 });
        }

        await user.markActive().save();
    } catch (error) {
        if (error instanceof ConcurrencyError) {
            // Another request changed the user after load(). Run the command again, or return 409.
            return new Response('Conflict', { status: 409 });
        }

        if (error instanceof ConsumerError) {
            console.error(error.toJSON());
            return new Response(null, { status: 202 });
        }

        switch (error.code) {
            case 'AGGREGATE_TYPE_MISMATCH':
                return new Response('Not found', { status: 404 });
            case 'AGGREGATE_FORGOTTEN':
                return new Response('Gone', { status: 410 });
        }

        throw error;
    }

    return new Response(null, { status: 204 });
}
```

`save()` does these steps:

1. If there are no new events, it returns the aggregate at once. It does not deliver earlier events.
2. It makes sure that the class of each new event is the class from the events folder. Without Vite, it loads the class with the `events` function first.
3. It sends all new events and the expected version to the event store, in one call. If there are consumers, the call also asks for the delivery lease of the aggregate.
4. The event store stores the events in one transaction, with a version check. If another request stored events for the aggregate first, `save()` throws a `ConcurrencyError`.
5. If `save()` gets the lease, it delivers the events to the consumers (see [Delivery](#delivery)). If another call holds the lease, `save()` does not deliver. The other call delivers the events.
6. It returns the aggregate.

If a call to the event store fails with a retryable error, the library calls it again with a new stub, after a short wait. A reset of the Durable Object, for example after a deploy, is such an error. The library tries 3 times at most, and not for an overloaded instance. A retry never stores an event two times.

`save()` registers its work with `waitUntil()`. If the client disconnects, the delivery gets up to 30 seconds more.

## Delivery

After `save()` stores the events, it delivers them to the consumers:

- The consumers get the events of each aggregate in version order. There is no order between two aggregates.
- The library delivers each event at least one time. After an error, a consumer can get an event again. Thus each consumer must be safe to run again for the same event.

The event store keeps a delivery cursor and a lease for each aggregate. Only the holder of the lease delivers the events of the aggregate:

1. If no other call holds the lease, `save()` gets it in the same call that stores the events.
2. It delivers the events in batches.
3. After each batch, it reports the delivered version to the event store. The event store then sends the events that other calls stored in the meantime, and `save()` delivers them too.
4. If another `save()` of the same aggregate holds the lease, this `save()` returns before its events are delivered. The holder of the lease delivers them.

Each report renews the lease for 60 seconds. If no report comes, the lease expires after 60 seconds. Then the next `save()` of the aggregate, or `redeliver()`, can take the lease and deliver the events. The lease belongs to the aggregate object. Thus a second `save()` of the same object, for example after a lost response, gets the lease again.

A reactor can call `save()` for the aggregate of the event that it gets. The new events come after the current batch. A reactor that makes a new aggregate must use the ULID of the event (see [Retries and duplicates](#retries-and-duplicates)).

### After a consumer error

If a consumer throws an error, the other consumers continue:

- The event store records the position of the failed consumer for this aggregate: the version before its failed event. The consumer is now behind.
- Later deliveries of this aggregate leave this consumer out. Thus its version order stays.
- The delivery is complete for the other consumers. They do not get the events again.
- The `save()` that holds the lease throws a `ConsumerError`. A `save()` that returned before (step 4) gets no error.

A catch-up gives the failed consumer the events that it did not get, in version order. No other consumer runs again. A catch-up runs:

- In `redeliver()` of a cron trigger, after a wait: 1 minute after the first failure, then doubled after each failure, up to 1 hour.
- After a later `save()` that delivers the events of the aggregate, also if a consumer of that delivery fails. The wait must be over. The catch-up runs after the response, with `waitUntil()`.
- At once, in `redeliver({ consumers: [SearchIndex] })` or in `redeliver()` of the aggregate class.

If each consumer of the batch fails, for example because all consumers write to the same database, the delivery stops as in version 0.3:

- Each consumer handled the events before its own failed event. Thus the events before the first failed event count as delivered, and the lease is free.
- The next `save()` of the aggregate, or `redeliver()`, delivers the events again to all consumers, from the first failed event.
- If the call that frees the lease also fails, the lease expires after 60 seconds.

A Worker that stops during a delivery leaves no record. Then the lease expires after 60 seconds, and the next delivery gives the batch again to all consumers.

A delivery round of more than 60 seconds can lose the order. If the consumers need more than 60 seconds for one batch, the lease expires. Then another call can deliver the same events at the same time, and a consumer can get an older event after a newer event. The same is true for one page of a catch-up.

Example: the second D1 database of `SearchIndex` is down for 20 minutes.

```js
// src/consumers/20-SearchIndex.js
import { env } from 'cloudflare:workers';
import { EventConsumer } from 'durable-events';
import UserCreated from '../events/UserCreated.js';

export default class SearchIndex extends EventConsumer {
    async handle(event) {
        if (event instanceof UserCreated) {
            await env.SEARCH_DB
                .prepare(`INSERT INTO user_search (ulid, email, version) VALUES (?, ?, ?)
                    ON CONFLICT (ulid) DO UPDATE SET email = excluded.email, version = excluded.version
                    WHERE excluded.version > user_search.version`)
                .bind(event.meta.aggregateUlid, event.email, event.meta.version)
                .run();
        }
    }
}
```

1. During the outage, `save()` throws a `ConsumerError`. The events are stored, and `UserProjection` has them. Return 202, as in [Use](#use).
2. After the outage, the cron trigger catches up `SearchIndex` (see [Redeliver](#redeliver)).
3. To catch up at once, without the wait, call `redeliver({ consumers: [SearchIndex] })` from an admin route. Call it again until `listBehind({ consumer: SearchIndex })` returns no rows.

### Redeliver

A stopped delivery waits for the next `save()` of the aggregate. A cron trigger with `redeliver()` delivers these events without a new `save()`. It also runs the catch-ups of the consumers that are behind, after their wait:

```jsonc
// wrangler.jsonc
{
    "triggers": { "crons": ["*/5 * * * *"] }
}
```

```js
// src/index.js
import { ConsumerError, redeliver, stats } from 'durable-events';

export default {
    async fetch(request) {
        // Your request handler, as in Use.
        return handleRequest(request);
    },

    async scheduled() {
        // The stopped deliveries first, then the catch-ups of the consumers that are behind.
        const { errors } = await redeliver({ limit: 50 });

        for (const { aggregateUlid, consumer, error } of errors) {
            console.error({ aggregateUlid, consumer: consumer ?? 'stopped delivery' }, error instanceof ConsumerError ? error.toJSON() : error);
        }

        const { behind, oldestBehindSince, stoppedDeliveries } = await stats();

        if (behind > 0 || stoppedDeliveries > 0) {
            console.warn(`${behind} behind since ${oldestBehindSince}, ${stoppedDeliveries} stopped`);
        }
    },
};
```

The options of `redeliver()`:

| Option | Default | Description |
|---|---|---|
| `store` | The `store` of `setupDurableEvents()` | The name of the event store instance. |
| `binding` | The `binding` of `setupDurableEvents()` | The name of the Durable Object binding, for example for a class with `static binding`. |
| `limit` | `100` | The maximum number of stopped deliveries, and the maximum number of catch-ups, for one call: an integer of 1 or more. |
| `consumers` | All consumers | Consumer classes of `setupDurableEvents()`. With this option, `redeliver()` runs only the catch-ups of these consumers, at once, without the wait. It does not deliver the stopped deliveries. |

`redeliver()` returns `{ aggregates, events, errors }`:

- `aggregates`: the number of deliveries and catch-ups without an error.
- `events`: the number of delivered events.
- `errors`: one `{ aggregateUlid, consumer, error }` item for each error. `consumer` is `null` for an error in the run of a stopped delivery. If `error.undelivered` is empty, only the consumers in `error.failures` failed. They are behind now, and the delivery does not stop any more.

An error does not stop the other aggregates. Without the option `consumers`, a failed catch-up stops the other catch-ups of the same consumer in this call. Thus an outage of the storage of one consumer costs few writes. `redeliver()` takes only the aggregates and consumers without an active lease, the oldest first.

For one aggregate, call `redeliver()` of its class. It delivers the stopped delivery, then it catches up each consumer that is behind, without the wait. It returns the number of delivered events. If there is nothing to deliver, or if another call delivers the events now, it returns 0. It throws the first error after all of them ran. If the ULID belongs to an aggregate of another class, it throws an error with the code `AGGREGATE_TYPE_MISMATCH`.

`redeliver()` needs the consumers of `setupDurableEvents()`. Without consumers, it throws an error with the code `USAGE`. The reason: without consumers, it marks the events as delivered.

```js
const delivered = await UserAggregateRoot.redeliver(userUlid);
```

`redeliver()` sweeps one instance: the `store` of `setupDurableEvents()`, or the instance that you name, for example `redeliver({ store: 'orders' })`. A Worker cannot list the instances of a binding. Thus, for the instances of `store(name)`, call `redeliver({ store: name })` for each name that you know. Else the next `save()` of the aggregate, or `store(name).redeliver(ulid)` of its class, delivers the events.

Without consumers, `save()` does not ask for a lease, and the event store records no delivery. A consumer that you add later does not get these events. Use `replay()` for them.

### Poison events

A poison event is an event that a consumer always fails on, for example because of a bug in the consumer or in an upcaster. The consumer stays behind for this aggregate. The other aggregates and the other consumers continue. The library never skips an event by itself.

1. Find the event with `listBehind()`. The rows have no payloads, thus you can log them.
2. Repair the consumer and deploy. Then call `redeliver({ consumers: [InvoiceProjection] })`.
3. Or, if the consumer must not get this event, skip exactly this event with `skip()`. The next catch-up gives the later events in version order.

```js
import { listBehind, redeliver, skip } from 'durable-events';
import InvoiceAggregateRoot from './aggregates/InvoiceAggregateRoot.js';
import InvoiceProjection from './consumers/20-InvoiceProjection.js';

// Step 1: the consumers that are behind.
const { rows, next } = await listBehind({ consumer: InvoiceProjection, limit: 50 });
// [{ consumer: 'InvoiceProjection', aggregateUlid: '01JC…', aggregateType: 'InvoiceAggregateRoot',
//    position: 6, failedVersion: 7, eventUlid: '01JD…', type: 'InvoiceLineAdded', sequence: 91234,
//    attempts: 9, retryAt: '…', since: '…', failedAt: '…',
//    error: { name: 'TypeError', message: "Cannot read properties of undefined (reading 'amount')" } }]

// Step 2: after the repair, the catch-up at once.
await redeliver({ consumers: [InvoiceProjection] });

// Step 3: or skip exactly the failed event, then catch up.
const { aggregateUlid, failedVersion } = rows[0];
const result = await skip({ consumer: InvoiceProjection, aggregateUlid, version: failedVersion });

if (result.busy) {
    // A catch-up of this consumer runs now. Try again after 60 seconds.
}

await InvoiceAggregateRoot.redeliver(aggregateUlid);
```

If each consumer of a delivery fails, or if an event cannot load, the delivery stops. For example, an upcaster fails. Then `listBehind()` shows a row with `consumer: null`. Its `failedVersion` is the first failed event, or the event that cannot load. Repair the cause, or skip this event for all consumers: `skip({ aggregateUlid, version: failedVersion })` without `consumer`. A consumer that is behind still gets this event in its catch-up.

The consumers get the events before an event that cannot load. Then the delivery or the catch-up stops just before that event. Thus `failedVersion` is always the event to repair or to skip.

The options of `listBehind()`:

| Option | Default | Description |
|---|---|---|
| `store` | The `store` of `setupDurableEvents()` | The name of the event store instance. |
| `binding` | The `binding` of `setupDurableEvents()` | The name of the Durable Object binding. |
| `consumer` | All rows | Only the rows of this consumer: a class, or a name. |
| `limit` | `50` | The maximum number of rows. |
| `after` | None | The `next` value of the earlier call, for the next page. |

`listBehind()` returns `{ rows, next }`. The stopped deliveries (`consumer: null`) come first. `next` is `null` on the last page. For a stopped delivery, `attempts` and `retryAt` are `null`.

The options of `skip()` are `store`, `binding`, `consumer` (a class or a name, optional), `aggregateUlid`, and `version`. `version` must be `failedVersion`, the version after the position. Else `skip()` throws an error with the code `USAGE`. `skip()` returns `{ skipped, position }`:

- `skipped: true`: the event is skipped, and `position` is its version.
- `skipped: false` and `busy: true`: a catch-up or a delivery runs now. Try again later.
- `skipped: false` without `busy`: the consumer has this event already, for example after a retry of the same call. Or there is no row (`position: null`).

The library keeps no record of a skipped event. Log the row of `listBehind()` before the skip.

## Retries and duplicates

A delivery can give the same event to a reactor two times. A client can send the same request two times, for example after a timeout. Two people can change the same aggregate one after the other. The version check of `save()` does not stop these cases. The three rules in this section stop them.

### A reactor that makes a new aggregate

A reactor that calls `start()` makes a new ULID at each run. After an error of the reactor, its catch-up gives the event again, and the reactor makes a second aggregate. A stopped delivery or a Worker that stops also gives the event again. Thus give the new aggregate the ULID of the event:

```js
// src/consumers/50-OpenInvoice.js
import { ConcurrencyError, ConsumerError, EventConsumer } from 'durable-events';
import OrderPlaced from '../events/OrderPlaced.js';
import InvoiceAggregateRoot from '../aggregates/InvoiceAggregateRoot.js';

export default class OpenInvoice extends EventConsumer {
    // replay() and rebuild() are for read models. This reactor changes state.
    static replay = false;

    async handle(event) {
        if (!(event instanceof OrderPlaced)) {
            return;
        }

        try {
            // One event, one invoice: the second run uses the same ULID.
            await InvoiceAggregateRoot.start(event.meta.eventUlid).open(event.meta.aggregateUlid, event.total).save();
        } catch (error) {
            // An earlier run stored the invoice already, or forget() erased it after that run.
            if (error instanceof ConcurrencyError || error.code === 'AGGREGATE_FORGOTTEN') {
                return;
            }

            // The invoice is stored, but a consumer of the invoice failed. That consumer catches up later.
            if (error instanceof ConsumerError) {
                console.error(error.toJSON());
                return;
            }

            throw error;
        }
    }
}
```

- The second run gets a `ConcurrencyError`, because the ULID has events already. The reactor then does nothing.
- After `forget()` of the invoice, the next run gets an error with the code `AGGREGATE_FORGOTTEN`. This also means that an earlier run made the invoice. Without this check, each redelivery of the order event fails.
- Catch the `ConsumerError` of the new aggregate. Else the reactor fails for the order event, and it stays behind for this order until its catch-up.
- Set `static replay = false`. Then `replay()` and `rebuild()` do not run the reactor. Without it, `replay()` makes an invoice for each old order without an invoice, for example for the orders from before the reactor.
- Use the ULID of an event for one new aggregate only. A second aggregate can also need the same event. Then let a second reactor react to an event of the first new aggregate, for example `InvoiceOpened`. The second reactor uses the ULID of that event.

### A create request that comes again

If the server makes the ULID with `start()`, a second request makes a second aggregate. Thus let the client make the ULID and send it. A second request with the same ULID then gets a `ConcurrencyError`:

```js
// src/create-user.js
import { ConcurrencyError, isUlid } from 'durable-events';
import UserAggregateRoot from './aggregates/UserAggregateRoot.js';

export async function createUser(request) {
    const { ulid, email } = await request.json();

    if (!isUlid(ulid)) {
        return new Response('The ULID is not valid.', { status: 400 });
    }

    try {
        await UserAggregateRoot.start(ulid).create(email).save();
    } catch (error) {
        if (error.code === 'AGGREGATE_FORGOTTEN') {
            return new Response('Gone', { status: 410 });
        }

        if (!(error instanceof ConcurrencyError)) {
            throw error;
        }

        // The ULID has events already. Return success only for the same data: a client can also send the ULID of another aggregate.
        const user = await UserAggregateRoot.load(ulid).catch((cause) => {
            if (cause.code === 'AGGREGATE_TYPE_MISMATCH') {
                return null;
            }

            throw cause;
        });

        if (user?.email !== email) {
            return new Response('Conflict', { status: 409 });
        }
    }

    return Response.json({ ulid }, { status: 201 });
}
```

The client sends the ULID in capital letters. `isUlid()` accepts only this form: 26 capital Crockford base32 characters. A client library can make a ULID with small letters. Then change it to capital letters before the request.

Handle a `ConsumerError` as in [Use](#use). With this rule, a client can also send the request again after a `ConsumerError`.

The check finds an aggregate of another class only in the same event store instance. A client can also send the ULID of an aggregate in another instance, for example of a class with `static storeName = null`. Then two aggregates have the same ULID. Thus a consumer must erase only the data of its own aggregate type in `forget()`, as `UserProjection` does (see [Consumers](#consumers)).

### Lost updates

Two people load the same order. The first person changes the address and saves. Then the second person changes the address and saves. The second change replaces the first change, but the second person did not see the first change. The version check of `save()` does not stop this, because each request loads the latest version.

Thus send the version to the client, and let the client send it back with each change. Use the `ETag` and `If-Match` headers:

```js
// src/order-address.js
import { ConcurrencyError, ConsumerError, isUlid } from 'durable-events';
import OrderAggregateRoot from './aggregates/OrderAggregateRoot.js';

export async function getOrder(orderUlid) {
    if (!isUlid(orderUlid)) {
        return new Response('Not found', { status: 404 });
    }

    const order = await OrderAggregateRoot.load(orderUlid);

    if (order.version === 0) {
        return new Response('Not found', { status: 404 });
    }

    return Response.json({ address: order.address }, { headers: { ETag: `"${order.version}"` } });
}

export async function changeAddress(request, orderUlid) {
    // Cloudflare can make an ETag weak, for example W/"3" for a compressed response.
    // The version is an exact number, thus the weak form is also correct here.
    const expected = request.headers.get('If-Match')?.replace(/^W\//, '') ?? null;

    if (expected === null) {
        return new Response('The If-Match header is necessary.', { status: 428 });
    }

    if (!isUlid(orderUlid)) {
        return new Response('Not found', { status: 404 });
    }

    const order = await OrderAggregateRoot.load(orderUlid);

    if (order.version === 0) {
        return new Response('Not found', { status: 404 });
    }

    // Another request changed the order after the client loaded it.
    if (expected !== `"${order.version}"`) {
        return new Response('The order changed. Load it again.', { status: 412 });
    }

    try {
        await order.changeAddress((await request.json()).address).save();
    } catch (error) {
        // Another request changed the order between load() and save().
        if (error instanceof ConcurrencyError) {
            return new Response('The order changed. Load it again.', { status: 412 });
        }

        // The change is stored, but a consumer failed. The client gets the new version.
        if (error instanceof ConsumerError) {
            console.error(error.toJSON());
            return new Response(null, { status: 202, headers: { ETag: `"${order.version}"` } });
        }

        throw error;
    }

    return new Response(null, { status: 204, headers: { ETag: `"${order.version}"` } });
}
```

## Replay

`replay()` gives the stored events of one event store instance to consumers again, in the order of storage. Use it to give the old events to a new consumer, or to repair a part of a read model.

```js
import { replay } from 'durable-events';
import UserProjection from './consumers/10-UserProjection.js';

const { lastSequence, events, done } = await replay({ consumers: [UserProjection], after: 0, limit: 5000 });
```

The options of `replay()`:

| Option | Default | Description |
|---|---|---|
| `consumers` | The consumers of `setupDurableEvents()`, without the consumers with `static replay = false` | The consumer classes to run. A class that is not in `setupDurableEvents()` is also possible. |
| `store` | The `store` of `setupDurableEvents()` | The name of the event store instance. `replay()` reads only this instance. |
| `binding` | The `binding` of `setupDurableEvents()` | The name of the Durable Object binding. |
| `after` | `0` | `replay()` gives only the events after this sequence number. |
| `until` | No limit | `replay()` gives only the events up to this sequence number, included. |
| `limit` | No limit | The maximum number of events for this call. |
| `types` | All types | Only the events of these event classes. Each class also matches its `formerNames`. |
| `aggregateUlid` | All aggregates | Only the events of this aggregate. |
| `createdFrom` | No limit | Only the events with `createdAt` at or after this time: a `Date` or an ISO 8601 string. |
| `createdBefore` | No limit | Only the events with `createdAt` before this time. |

All filters apply together. The event store applies them in SQL, thus only the matching events go to the Worker and through the upcasters.

`replay()` returns `{ lastSequence, events, done }`:

- `lastSequence`: the last sequence number that `replay()` examined.
- `events`: the number of events that the consumers got.
- `done`: `true` if no event is left. If `done` is `false`, call `replay()` again with `after: lastSequence` and the same filters.

One request has limited time. Thus, for many events, give a `limit`, and continue in the next request:

```js
import { replay } from 'durable-events';
import SignupStats from './consumers/30-SignupStats.js';
import UserCreated from './events/UserCreated.js';

// An admin route: call it again with ?after=<next> until next is null.
export async function replaySignups(url) {
    const { lastSequence, done } = await replay({
        consumers: [SignupStats],
        types: [UserCreated],
        createdFrom: '2026-10-01T00:00:00.000Z',
        createdBefore: '2026-11-01T00:00:00.000Z',
        after: Number(url.searchParams.get('after') ?? 0),
        limit: 500,
    });

    return Response.json({ next: done ? null : lastSequence });
}
```

More examples:

```js
// All events of one aggregate.
await replay({ consumers: [UserProjection], aggregateUlid: userUlid });

// The events after sequence 120000, up to and including sequence 125000.
await replay({ consumers: [UserProjection], after: 120_000, until: 125_000 });
```

`createdAt` is the time of `recordThat()` in the Worker. It is not the time of the delivery. Thus do not use the time filters to repair a read model that you restored from a backup. A delivery after the backup time can have events with an earlier `createdAt`.

If a consumer throws an error, `replay()` throws a `ConsumerError` with `resumeAfter` and `sequence`. All consumers have the events up to `resumeAfter`. `sequence` is the sequence number of the failed event. Repair the cause. Then call `replay()` with `after: error.resumeAfter`. In `replay()`, the first consumer error stops the replay, and the later consumers do not get the page.

- `replay()` gives the events in pages of up to 1,000 events, in consumer-major order for each page.
- It runs the upcasters. It does not give the events of forgotten aggregates.
- A filter on `types` or on time has no index. Thus the event store examines each event in the range. One call to the event store examines at most 10,000 sequence numbers, and `replay()` continues with the next range.
- In `replay()`, `event.meta.aggregateType` is the stored aggregate type. For a class with `formerNames`, it can be a former name.
- A consumer with `static replay = false` does not run. If `consumers` has such a class, `replay()` throws an error.
- `replay()` reads one instance. For a read model with the events of more instances, call `replay()` for each instance.

### Replay and live deliveries

`replay()` does not change the deliveries. The normal deliveries continue at the same time. Thus a consumer can get an older event from `replay()` after a newer event from `save()`.

- For a read model that has the older events already, the version guard of `UserProjection` is correct. The older events change nothing.
- For a read model that is empty, the version guard is not sufficient. An event that changes only a part of a row can get lost. For example, `replay()` writes version 1, a live delivery writes version 3, and then `replay()` gives version 2. `WHERE version < 2` refuses version 2. Use `rebuild()` for an empty read model (see [Rebuild](#rebuild)).

`replay()` ends only after a read that finds no more events. This read comes after the consumers handled the earlier events. Thus a live event that a `save()` stores after this read comes after the replayed events. With `until`, `replay()` ends at `until` without this read.

In a busy instance, new events can arrive during each page. Then a `replay()` without `until` continues until the traffic stops, and each call with a `limit` returns `done: false`. For a busy instance, give `until` as the last sequence number at the start:

```js
import { replay, stats } from 'durable-events';

// An admin route: the first call gets until. Each later call gives the same until with ?after=<next>&until=<until>.
export async function replayBusy(url) {
    const until = Number(url.searchParams.get('until') ?? (await stats()).lastSequence);
    const after = Number(url.searchParams.get('after') ?? 0);
    const { lastSequence, done } = await replay({ consumers: [SignupStats], after, until, limit: 500 });

    return Response.json({ next: done ? null : lastSequence, until });
}
```

## Rebuild

`rebuild()` makes the read model of one consumer again, from all events of one instance. During the rebuild, the live deliveries of this instance leave the consumer out. Thus no live event comes between the events of the rebuild, and the consumer gets the events of each aggregate in version order.

The steps:

1. `rebuild({ consumer, start: true })` starts the pause. The live deliveries leave the consumer out from now on. The other consumers continue.
2. The rebuild waits 65 seconds. Then each delivery that got a page before the pause has ended.
3. The next call calls `reset({ store })` of the consumer one time, if the start had `reset: true`. Then it gives all events from the first event, in the order of storage.
4. Each later call continues after the last event that the consumer handled.
5. When no event is left, the pause ends in the same transaction as the last read. Thus each later event goes to the consumer in a live delivery.

```js
// src/consumers/10-UserProjection.js: the consumer of Consumers, with reset().
export default class UserProjection extends EventConsumer {
    // handle() and forget() as in Consumers.

    // rebuild() with reset: true calls this method one time, before the first event.
    // If the Worker stops before the first event, the next call calls reset() again.
    async reset({ store }) {
        // The table users has only the users of the instance 'global'. With more instances, keep a store
        // column in the table, and delete only these rows: DELETE FROM users WHERE store = ?
        await env.DB.prepare('DELETE FROM users').run();
    }
}
```

```js
// src/index.js
import './event-sourcing.js';
import { ConsumerError, rebuild, redeliver } from 'durable-events';
import UserProjection from './consumers/10-UserProjection.js';

export { EventStore } from 'durable-events';

export default {
    async fetch(request, env) {
        const url = new URL(request.url);

        // POST /admin/rebuild/users: one time. Until done is true, the table users is not complete.
        if (request.method === 'POST' && url.pathname === '/admin/rebuild/users') {
            if (request.headers.get('authorization') !== `Bearer ${env.ADMIN_TOKEN}`) {
                return new Response('Forbidden', { status: 403 });
            }

            return Response.json(await rebuild({ consumer: UserProjection, start: true, reset: true }), { status: 202 });
        }

        return handleRequest(request); // Your request handler, as in Use.
    },

    // wrangler.jsonc: "triggers": { "crons": ["* * * * *"] }
    async scheduled() {
        try {
            const { events, lastSequence, done } = await rebuild({ consumer: UserProjection, limit: 500 });

            if (events > 0) {
                console.log(`UserProjection: ${events} events, sequence ${lastSequence}, done: ${done}`);
            }
        } catch (error) {
            if (!(error instanceof ConsumerError)) {
                throw error;
            }

            // UserProjection stays paused. Repair it and deploy. Or skip this one event:
            // await rebuild({ consumer: UserProjection, skip: error.sequence });
            console.error(error.toJSON());
        }

        await redeliver({ limit: 50 });
    },
};
```

The options of `rebuild()`:

| Option | Default | Description |
|---|---|---|
| `consumer` | (required) | A consumer class of `setupDurableEvents()`. A consumer with `static replay = false` causes an error. |
| `start` | `false` | `true`: start the rebuild. For a rebuild that runs already, `start` changes nothing. |
| `reset` | `false` | `true`: call `reset()` of the consumer before the first event. Only together with `start: true`. |
| `skip` | None | The sequence number of the failed event (`error.sequence`). The rebuild skips this event and continues. |
| `limit` | `500` | The maximum number of events for this call. |
| `store` | The `store` of `setupDurableEvents()` | The name of the event store instance. |
| `binding` | The `binding` of `setupDurableEvents()` | The name of the Durable Object binding. |

`rebuild()` returns `{ done, events, lastSequence }`:

- `done`: `true` if the rebuild is complete and the consumer gets live events again. A call without a running rebuild also returns `done: true`.
- `events`: the number of events that the consumer got in this call.
- `lastSequence`: the sequence number of the last event that the consumer got.
- `waiting: true`: the wait of 65 seconds is not over.
- `busy: true`: another call runs the rebuild now. Only one call runs a rebuild at a time.

Rules:

- If the consumer throws an error, `rebuild()` throws a `ConsumerError` with `sequence` and `resumeAfter`. The consumer stays paused. Repair it and call `rebuild()` again, or call `rebuild({ consumer, skip: error.sequence })`.
- `reset()` must erase only the data of the instance `store`. Each instance has its own rebuild. If a read model has the data of more instances, rebuild each instance.
- `reset()` must be safe to run again. If the Worker stops after `reset()` and before the first event, the next call calls it again. If `reset()` throws an error, the next call calls it again.
- `reset()` must end in less than 60 seconds, the time of the lease. After 60 seconds, another call can start the rebuild again, and the first `reset()` can then erase its events. For a large table, write to a new table, or use one fast `DELETE`.
- If an event cannot load, `rebuild()` throws its error with `sequence`. The consumer gets the events before it, and it stays paused. Deploy the code that can load the event, or call `rebuild({ consumer, skip: error.sequence })`.
- There is no cancel. A rebuild ends only when `done` is `true`. If the consumer lost its `reset()` method, add the method again.
- A `replay()` page that started before the rebuild and runs for more than 65 seconds can write events after `reset()`. Do not run a `replay()` of the consumer while you start its rebuild.
- Each call of `rebuild()` commits its position after the consumer handled the events. If the Worker stops, the next call gives the last page again.
- After the end of the pause, the consumer can get some older events again from a live delivery. The version guard ignores them.
- While a rebuild pauses a consumer, `replay()` throws an error for this consumer, and `redeliver()` does not catch it up. The rebuild deletes the rows of the consumer in the table `behind`, because it gives all events.
- One page has up to 1,000 events. Each event that the consumer writes to D1 is one subrequest. Thus give a `limit` that fits the limits of one Worker invocation, for example 500.
- A rebuild leaves the read model incomplete until `done` is `true`. For a read model that must stay complete, use a new consumer with a new table:
  1. Deploy a new consumer with a new table, for example `UserProjectionV2` and `users_v2`. Give it a `reset()` that erases only `users_v2`.
  2. Rebuild it with `start: true` and `reset: true`. The reset erases the rows that live events wrote before the pause.
  3. When `done` is `true`, read from the new table.
  4. Remove the old consumer.

## Run and deploy

```bash
npx vite dev
```

```bash
npx vite build && npx vite preview
```

```bash
npx vite build && npx wrangler deploy
```

`wrangler deploy` uses the configuration that `vite build` writes to `dist/`. Before the first deploy, create the D1 database and put its ID in `wrangler.jsonc`.

Old code cannot load an aggregate that has events from newer code: an event of a new class, an event of a newer upcaster version, or an event with a new class name. `load()` then throws an error with the code `UNKNOWN_EVENT`. A delivery and `replay()` in old code fail in the same way. This can occur during a gradual deployment, or after a rollback. Thus:

- Add a new event class one deploy before your code records it.
- Do not roll back past a deploy that stored such events.

## Event store instances

By default, one Durable Object instance with the name `'global'` keeps the events of all aggregates. The aggregates share its limits: 10 GB of storage (then `save()` fails with `SQLITE_FULL`), approximately 70 to 170 commands each second, and one location near its first request. With consumers, one command makes 3 calls to the instance: `load()`, the store call, and one delivery report.

The option `store` of `setupDurableEvents()` changes the default instance:

```js
setupDurableEvents({
    events: import.meta.glob('./events/*.js', { eager: true, import: 'default' }),
    consumers: import.meta.glob('./consumers/*.js', { eager: true, import: 'default' }),
    store: 'main',
});
```

`static storeName` gives one instance with a name to all aggregates of a class:

```js
export default class OrderAggregateRoot extends AggregateRoot {
    static storeName = 'orders';
}
```

Your code can also name the instance for each call, for example one instance for each tenant:

```js
const order = await OrderAggregateRoot.store(`tenant-${tenantId}`).load(orderUlid);
await order.place(items).save();
```

`store(name)` returns an object with `load()`, `history()`, `start()`, `forget()`, and `redeliver()`. `save()` uses the same instance as `load()` or `start()`. Give the same name for an aggregate each time. With a different name, the aggregate looks empty.

`event.meta.store` has the name of the instance of each event. A consumer can use it to find the same instance, for example the instance of a tenant: `InvoiceAggregateRoot.store(event.meta.store)`. For a class with `static storeName = null` and one instance for each aggregate, `event.meta.store` can be the ULID of the aggregate. Do not give this value to `store()` of another class. Else the aggregate of that class goes into the instance of the first aggregate.

The library selects the instance in this order: the name of `store(name)`, then `static storeName`, then the `store` of `setupDurableEvents()`. Call `setupDurableEvents()` one time, at the start of the module, as in [Setup](#setup). For an instance for each request, for example for each tenant, use `store(name)`, not a new `setupDurableEvents()`.

For a class that must always get a name from your code, set `static storeName = null`. Then `load()`, `start()`, `forget()`, and `redeliver()` without `store(name)` throw an error with the code `USAGE`. For example, one instance for each chat:

```js
export default class ChatAggregateRoot extends AggregateRoot {
    static storeName = null;
}

const chat = await ChatAggregateRoot.store(chatUlid).load(chatUlid);
```

All instances of a binding share one set of names. For example, `store('global')` gives the `'global'` instance. Thus start each name with a prefix, for example `tenant-`.

`replay()`, `redeliver()`, `rebuild()`, `listBehind()`, `skip()`, and `stats()` use one instance: the `store` of `setupDurableEvents()`, or the `store` option of the call. A Worker cannot list the instances of a binding. Thus, for the instances of `store(name)`, call these functions for each name that you know.

Two options of `setupDurableEvents()` apply to all event store instances:

```js
setupDurableEvents({
    events: import.meta.glob('./events/*.js', { eager: true, import: 'default' }),
    consumers: import.meta.glob('./consumers/*.js', { eager: true, import: 'default' }),
    jurisdiction: 'eu',
    locationHint: 'weur',
});
```

- `jurisdiction`: the instances keep their data in this jurisdiction, for example `'eu'`.
- `locationHint`: Cloudflare makes a new instance near this location, for example `'weur'`. The hint applies only when Cloudflare makes the instance, at its first call. It does not move an instance.

CAUTION: Select the jurisdiction before production. In a jurisdiction, the same name gives another instance. Thus after a change, the stored aggregates look empty.

CAUTION: Select the instance of each aggregate before production, also the `store` of `setupDurableEvents()`. The library does not move stored events to another instance. Thus after a change, the stored aggregates look empty.

## Errors

Each error that the library makes is a `DurableEventsError` with a `code`. Use the `code`, or `instanceof` for `ConcurrencyError` and `ConsumerError`. Two kinds of errors are not a `DurableEventsError`: an error from the network, and an error that your command or `applyEvents()` throws in `recordThat()`.

| Code | Cause | Action |
|---|---|---|
| `CONCURRENCY` | A `ConcurrencyError`. Another request stored events for the same aggregate first. | Load the aggregate again. Then run the command again, or return 409. |
| `CONSUMER_FAILED` | A `ConsumerError`. A consumer threw an error. The events are stored. | Do not run the command again. Log `error.toJSON()`. The action depends on the function that threw (see below). For an event that always fails, see [Poison events](#poison-events). |
| `INVALID_ULID` | The ULID is not valid. | For a ULID from a request, use `isUlid()` before `load()`. Return 404 for a ULID that is not valid. |
| `AGGREGATE_TYPE_MISMATCH` | The ULID belongs to an aggregate of another class. | Return 404. Make sure that the code uses the correct class. |
| `AGGREGATE_FORGOTTEN` | `forget()` erased the aggregate. | Return 404 or 410. |
| `PAYLOAD_TOO_LARGE` | The payload and the metadata of an event have more than 1,900,000 bytes together. `recordThat()` throws, and the aggregate does not change. | Make the payload smaller. For example, keep a large file in R2. Put only its key in the event. |
| `UNKNOWN_EVENT` | This code cannot read a stored event. There is no class for its name, or its schema version is higher than the version of the class. Usually the event comes from newer code. | Deploy the newer code. Do not remove event classes or upcasters. |
| `USAGE` | An error in the code, in the configuration, or in the stored data. | Correct the cause. A retry does not repair it. |

`ConcurrencyError` has the fields `aggregateType`, `aggregateUlid`, `expectedVersion` (the version that `save()` expected), and `actualVersion` (the last stored version). `storedEvents` has the new events that the event store has already, from an earlier `save()` of the same object with a lost response. Usually it is empty. The aggregate removes these events from `unsavedEvents`, and the next delivery of the aggregate gives them to the consumers.

`ConsumerError` has these fields:

| Field | Description |
|---|---|
| `consumer` | The class name of the consumer that failed. If more than one failed, the consumer that stopped the delivery, or else the first one. |
| `aggregateUlid` | The ULID of the aggregate. |
| `event` | The event at which the consumer failed. |
| `events` | The events of the failed call: the failed event. |
| `failures` | One `{ consumer, cause, event }` item for each consumer that failed. |
| `undelivered` | The metadata (`eventUlid`, `type`, `aggregateType`, `aggregateUlid`, `store`, `version`) of the events that the next delivery gives again to all consumers. If only some consumers failed, it is empty: the failed consumers catch up later. |
| `resumeAfter` | From `replay()` and `rebuild()`. For `replay()`: all consumers have the events up to this sequence number, thus call `replay()` with `after: error.resumeAfter`. For `rebuild()`: the position that the rebuild committed. The next `rebuild()` call continues after it. |
| `sequence` | From `replay()` and `rebuild()`: the sequence number of the failed event. For `rebuild()`, `rebuild({ consumer, skip: error.sequence })` skips this event. |
| `cause` | The original error. |
| `toJSON()` | The data for a log, without payloads. |

`event`, `events`, `failures`, and the `storedEvents` of a `ConcurrencyError` are not enumerable. Thus a logger that copies the enumerable properties of an error does not copy the payloads, for example personal data.

After a `ConsumerError` from `save()`, do not run the command again. The events are stored, and the aggregate has the new state. The failed consumers catch up after their wait. After a stop of the delivery, the next `save()` of the aggregate, or `redeliver()`, delivers the events again.

A `ConsumerError` from another function needs another action:

- From `forget()`: repair the consumer, then call `forget()` again.
- From `replay()`: repair the cause, then call `replay()` with `after: error.resumeAfter`.
- From `rebuild()`: repair the cause and call `rebuild()` again, or skip the event with `rebuild({ consumer, skip: error.sequence })`.
- From `redeliver()` in its `errors`: as from `save()`.

For another error from `save()`, for example a lost connection to the event store, the events can be stored or not:

- If `unsavedEvents` still has the events, call `save()` again on the same object. Then the event store has each event one time, and the consumers get the events.
- If you do not call `save()` again, the consumers get the stored events only at the next `save()` of the aggregate, or with `redeliver()`. The lease of the failed call can delay this for 60 seconds.

The Worker can stop at start-up with the error "the build tool changed the class names". Then set `keepNames` (Vite), or remove `"keep_names": false` (wrangler). A second message about a missing `EventStore` export comes from the same cause.

## Limits

- The payload and the metadata of one event must be 1,900,000 bytes or less together, as UTF-8 JSON.
- The new events of one `save()`, with their metadata, must be less than 32 MiB together. This is a limit of Cloudflare RPC.
- `load()` reads the events in pages. Thus the limits for one aggregate are the storage of its instance (10 GB, shared with the other aggregates of a `'global'` instance), and the time and memory of the Worker to apply all events. There are no snapshots. Thus keep each aggregate small.

On the Workers Free plan, Durable Objects can write 100,000 rows each day, and keep 5 GB in total (1 GB for each instance). After the daily limit, writes fail until 00:00 UTC.

With consumers, one `save()` of one event writes 4 rows: 2 for the event and its index, and 2 for the delivery row. Each more event in the same `save()` writes 2 rows. The first `save()` in a new instance writes 11 rows more, for the tables. Thus the Free plan allows approximately 25,000 events each day, with one event for each `save()`.

After a failure, the event store writes more rows:

- Each consumer that fails while other consumers continue writes 1 row in the table `behind`.
- A catch-up writes 2 rows: 1 for its lease, and 1 for its result. Each more page of 100 events writes 1 row.
- A failed catch-up writes 2 rows. Two rules limit these writes during an outage. The wait after each failure grows up to 1 hour. And one `redeliver()` call stops the other catch-ups of a failed consumer.
- A stopped delivery writes 2 rows at each try: 1 for its lease, and 1 for its result. It has no wait, thus each `redeliver()` call tries it again. With a cron every 5 minutes, one stopped delivery writes 576 rows each day. One call tries at most `limit` stopped deliveries, thus it writes at most 2 rows for each unit of `limit`. With the default `limit` of 100 and a cron every 5 minutes, the stopped deliveries write at most 57,600 rows each day. Thus watch `stats().stoppedDeliveries`, and repair the consumers fast.

These numbers are measured in local workerd.

## Monitoring

`stats()` gives these values for one event store instance:

```js
import { stats } from 'durable-events';

// The store of setupDurableEvents(). For another instance: stats({ store: 'orders' }).
const { databaseSize, lastSequence, pendingDeliveries, stoppedDeliveries, behind, oldestBehindSince, rebuilding } = await stats();
```

- `databaseSize`: the size of the database in bytes. Compare it with the limit of the instance. Then you get a warning before `save()` fails with `SQLITE_FULL`.
- `lastSequence`: the sequence number of the last stored event.
- `pendingDeliveries`: the number of aggregates with a delivery that is not complete. This includes the deliveries that run now. Thus a busy, healthy instance shows a value above 0.
- `stoppedDeliveries`: the number of deliveries that wait without an active lease. Each consumer failed, an event cannot load (see [Poison events](#poison-events)), or the Worker stopped during the delivery. A healthy instance shows 0, also when it is busy. Use this value for an alert. Read the errors in the result of `redeliver()`, or in `listBehind()`.
- `behind`: the number of consumers that are behind, counted once for each aggregate. `oldestBehindSince`: the time of the oldest first failure, or `null`. If `behind` does not go back to 0, read `listBehind()`.
- `rebuilding`: the names of the consumers that a rebuild pauses.

`stats()` uses the `binding`, the `jurisdiction`, and the `locationHint` of `setupDurableEvents()`. The options of `stats()` are `store` and `binding`.

## Without Vite

Wrangler alone cannot find files. Give the events as a function, and the consumers as an array:

```js
import { setupDurableEvents } from 'durable-events';
import UserProjection from './consumers/10-UserProjection.js';
import WelcomeEmail from './consumers/90-WelcomeEmail.js';

setupDurableEvents({
    events: (name) => import(`./events/${name}.js`),
    consumers: [UserProjection, WelcomeEmail],
});
```

The consumers run in the order of the array. Do not set `"keep_names": false` in `wrangler.jsonc`.

## Testing your aggregates

`fromHistory(ulid, events)` gives an aggregate with the given events, without the event store. The events get the versions 1, 2, and more. `unsavedEvents` shows the events that a command records. Thus a test has three parts: the given events, the command, and the expected events.

```js
// test/UserAggregateRoot.test.js
import { expect, it } from 'vitest';
import { ulid } from 'durable-events';
import '../src/event-sourcing.js';
import UserAggregateRoot from '../src/aggregates/UserAggregateRoot.js';
import UserCreated from '../src/events/UserCreated.js';
import UserMarkedActive from '../src/events/UserMarkedActive.js';

it('marks a new user as active', () => {
    // Given
    const user = UserAggregateRoot.fromHistory(ulid(), [new UserCreated('otar@example.com')]);

    // When
    user.markActive();

    // Then
    expect(user.unsavedEvents).toHaveLength(1);
    expect(user.unsavedEvents[0]).toBeInstanceOf(UserMarkedActive);
});

it('records no event for a user that is active already', () => {
    const user = UserAggregateRoot.fromHistory(ulid(), [new UserCreated('otar@example.com'), new UserMarkedActive()]);

    user.markActive();

    expect(user.unsavedEvents).toEqual([]);
});
```

`fromHistory()` needs `setupDurableEvents()`. Thus the test imports `src/event-sourcing.js`. An aggregate from `fromHistory()` cannot save.

A given event can also be an event from the library: from `testEvent()`, from `history()`, or from `unsavedEvents`. `fromHistory()` keeps its `eventUlid`, `store`, `createdAt`, and `custom`. It sets the aggregate and the version itself.

### Rules with time

A new event gets its `createdAt` from the clock of the runtime. In a test, `vi.useFakeTimers()` and `vi.setSystemTime()` set this clock. For a given event, give the time to `testEvent()` (see [Testing your consumers](#testing-your-consumers)):

```js
import { afterEach, expect, it, vi } from 'vitest';
import { testEvent, ulid } from 'durable-events';
import '../src/event-sourcing.js';
import TrialAggregateRoot from '../src/aggregates/TrialAggregateRoot.js';
import TrialStarted from '../src/events/TrialStarted.js';

afterEach(() => {
    vi.useRealTimers();
});

it('ends a trial only after 14 days', () => {
    const history = [testEvent(new TrialStarted(), { createdAt: '2026-01-01T00:00:00.000Z' })];

    vi.useFakeTimers();
    vi.setSystemTime(new Date('2026-01-10T00:00:00.000Z'));

    expect(() => TrialAggregateRoot.fromHistory(ulid(), history).end()).toThrow('The trial runs for 14 days.');
});
```

The library imports `cloudflare:workers`. Thus the tests run in the Workers runtime, with `@cloudflare/vitest-plugin`. The tests of this library use the same setup (`vitest.config.js` and `test/wrangler.jsonc`):

```bash
npm install -D vitest @cloudflare/vitest-plugin
```

```js
// vitest.config.js
import { cloudflareTest } from '@cloudflare/vitest-plugin';
import { defineConfig } from 'vitest/config';

export default defineConfig({
    plugins: [cloudflareTest({ wrangler: { configPath: './wrangler.jsonc' } })],
});
```

## Testing your consumers

`testEvent(event, meta)` returns an event as a consumer gets it: a frozen copy, with `meta`. A test gives these events to `handle()` or `handleAll()`. Thus a test can give the events in any order, and the same event two times:

```js
// test/UserProjection.test.js
import { env } from 'cloudflare:workers';
import { beforeAll, expect, it } from 'vitest';
import { testEvent, ulid } from 'durable-events';
import '../src/event-sourcing.js';
import UserProjection from '../src/consumers/10-UserProjection.js';
import UserCreated from '../src/events/UserCreated.js';
import UserMarkedActive from '../src/events/UserMarkedActive.js';

beforeAll(async () => {
    await env.DB.prepare('CREATE TABLE IF NOT EXISTS users (ulid TEXT PRIMARY KEY, email TEXT NOT NULL, active INTEGER NOT NULL, version INTEGER NOT NULL)').run();
});

it('keeps the newer row if an older event comes again', async () => {
    const projection = new UserProjection();
    const aggregateUlid = ulid();

    await projection.handle(testEvent(new UserCreated('otar@example.com'), { aggregateUlid, version: 1 }));
    await projection.handle(testEvent(new UserMarkedActive(), { aggregateUlid, version: 2 }));
    await projection.handle(testEvent(new UserCreated('otar@example.com'), { aggregateUlid, version: 1 }));

    const row = await env.DB.prepare('SELECT active, version FROM users WHERE ulid = ?').bind(aggregateUlid).first();
    expect(row).toEqual({ active: 1, version: 2 });
});
```

The meta values of `testEvent()`:

| Value | Default |
|---|---|
| `eventUlid` | A new ULID |
| `aggregateType` | `'TestAggregateRoot'` |
| `aggregateUlid` | A new ULID |
| `store` | `'global'` |
| `version` | `1` |
| `createdAt` | The current time |
| `custom` | `{}` |

The `type` comes from the class of the event. A given `createdAt` must have the form of `toISOString()`, for example `'2026-01-01T00:00:00.000Z'`. This is the form that `recordThat()` stores. `testEvent()` needs `setupDurableEvents()`, the same as `fromHistory()`. Use `testEvent()` only in tests. In production code, `recordThat()` makes the events.

## Tests

To run the tests of this library:

```bash
npm test
```

## Upgrade notes

Read [CHANGELOG.md](CHANGELOG.md) before you upgrade. It has the changes and the upgrade steps of each version.

## License

MIT. See [LICENSE](LICENSE).
