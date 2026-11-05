# durable-events

Simple event sourcing for Cloudflare Workers. A SQLite-backed Durable Object is the event store.

- Events are plain classes with a payload.
- Aggregate roots have ULID identifiers.
- After `save()` stores the events, it delivers them to the consumers (projectors and reactors) in the same request. There are no queues.
- The consumers get the events of each aggregate in version order, at least one time.
- One event store for all aggregates, one event store for each aggregate, or one event store for each name that your code gives.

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
- `replay()` does not give the events of the aggregate, and the delivery of its events stops.
- The event store keeps the other values of `event.meta`: the ULIDs, the types, the version, and the time.

If `forget()` of a consumer throws an error, the other consumers still run. Then `forget()` throws a `ConsumerError`, and the payloads are erased already. Repair the consumer. Then call `forget()` again.

A delivery of the aggregate can run at the same time as `forget()`. Then `forget()` stops it, so that no consumer gets an event of the aggregate after its own `forget()`:

- A delivery in the same isolate stops at once, also in a batch that it has in memory. This includes a consumer that calls `forget()` for the aggregate of its event.
- For a delivery in another request, `forget()` waits until the delivery reports its batch. Then the delivery stops. `forget()` waits for approximately 70 seconds at most, because a lease expires after 60 seconds.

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
| `static defaultStore` | `'global'` (default) or `'per-aggregate'`. |
| `static storeName` | The name of one event store instance for all aggregates of the class. It replaces `defaultStore`. |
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
| `handleAll(events)` | Optional. Gets all events of a batch in one call, as a frozen array. Then the library does not call `handle()`. Use it for a batch write, for example `env.DB.batch()`. |
| `forget(aggregateUlid, aggregateType)` | `forget()` of an aggregate calls this method. Erase the data of the aggregate here. |
| `static independent` | `true`: if this consumer fails, the other consumers still get the events. This consumer does not get the events of the failed delivery again. Repair its data with `replay()`. The default is `false`. |
| `static replay` | `false`: `replay()` does not run this consumer, for example a consumer that sends emails. The default is `true`. |

The library delivers in consumer-major order. The first consumer gets all events of a batch, then the next consumer gets them. A batch is the new events of one `save()`, or one page of stored events. A page has 100 events at most.

The order of the consumers:

- For an array, the order of the array.
- For a Vite glob, the order of the file paths. `setupDurableEvents()` sorts the paths by character code: digits before capital letters, capital letters before small letters, and `10` before `2`.

Thus start the file name of each consumer with a number, for example `10-UserProjection.js` and `90-WelcomeEmail.js`. Give all numbers the same count of digits. Put consumers with side effects, for example an email, after the consumers that write read models. If a consumer that is not independent fails, the later consumers do not get the batch.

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

If a consumer throws an error, the delivery stops, and the lease is free:

- No event of the failed batch counts as delivered.
- The `save()` that holds the lease throws a `ConsumerError`. A `save()` that returned before (step 4) gets no error.
- The next `save()` of the aggregate, or `redeliver()`, delivers the events again, from the first event of the failed batch. The consumers before the failed consumer get these events again.

If the call that frees the lease also fails, the lease expires after 60 seconds.

CAUTION: Repair a consumer that always fails. Until the repair, the failed consumer and the later consumers get no later events of this aggregate. The consumers before it get the same events again at each try. After the repair, call `redeliver()`.

A delivery round of more than 60 seconds can lose the order. If the consumers need more than 60 seconds for one batch, the lease expires. Then another call can deliver the same events at the same time, and a consumer can get an older event after a newer event.

### Redeliver

A stopped delivery waits for the next `save()` of the aggregate. A cron trigger with `redeliver()` delivers these events without a new `save()`:

```jsonc
// wrangler.jsonc
{
    "triggers": { "crons": ["*/5 * * * *"] }
}
```

```js
// src/index.js
import { ConsumerError, redeliver } from 'durable-events';

export default {
    async fetch(request) {
        // Your request handler, as in Use.
        return handleRequest(request);
    },

    // Delivers the events of the 'global' instance that not all consumers got.
    async scheduled() {
        const { errors } = await redeliver();

        for (const { aggregateUlid, error } of errors) {
            console.error(aggregateUlid, error instanceof ConsumerError ? error.toJSON() : error);
        }
    },
};
```

The options of `redeliver()`:

| Option | Default | Description |
|---|---|---|
| `store` | `'global'` | The name of the event store instance. |
| `binding` | The `binding` of `setupDurableEvents()` | The name of the Durable Object binding, for example for a class with `static binding`. |
| `limit` | `100` | The maximum number of aggregates for one call: an integer of 1 or more. |

`redeliver()` returns `{ aggregates, events, errors }`: the number of aggregates without an error, the number of delivered events, and one `{ aggregateUlid, error }` item for each aggregate with an error. An error of one aggregate does not stop the other aggregates. `redeliver()` takes only the aggregates without an active lease, the oldest first.

For one aggregate, call `redeliver()` of its class. It returns the number of delivered events. If there is nothing to deliver, or if another call delivers the events now, it returns 0. If the ULID belongs to an aggregate of another class, it throws an error with the code `AGGREGATE_TYPE_MISMATCH`.

`redeliver()` needs the consumers of `setupDurableEvents()`. Without consumers, it throws an error with the code `USAGE`, because it would mark the events as delivered.

```js
const delivered = await UserAggregateRoot.redeliver(userUlid);
```

A Worker cannot list the instances of a binding. Thus a sweep is not possible for `'per-aggregate'` instances. For them, the next `save()` of the aggregate, or `redeliver(ulid)` of its class, delivers the events. For an instance with a name, give the name, for example `redeliver({ store: 'orders' })`.

Without consumers, `save()` does not ask for a lease, and the event store records no delivery. A consumer that you add later does not get these events. Use `replay()` for them.

## Retries and duplicates

A delivery can give the same event to a reactor two times. A client can send the same request two times, for example after a timeout. Two people can change the same aggregate one after the other. The version check of `save()` does not stop these cases. The three rules in this section stop them.

### A reactor that makes a new aggregate

A reactor that calls `start()` makes a new ULID at each run. After a consumer error, the delivery gives the event again, and the reactor makes a second aggregate. Thus give the new aggregate the ULID of the event:

```js
// src/consumers/50-OpenInvoice.js
import { ConcurrencyError, ConsumerError, EventConsumer } from 'durable-events';
import OrderPlaced from '../events/OrderPlaced.js';
import InvoiceAggregateRoot from '../aggregates/InvoiceAggregateRoot.js';

export default class OpenInvoice extends EventConsumer {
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

            // The invoice is stored, but a consumer of the invoice failed. redeliver() delivers its events later.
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
- After `forget()` of the invoice, the next run gets an error with the code `AGGREGATE_FORGOTTEN`. This also means that an earlier run made the invoice. Without this check, each redelivery and each `replay()` of the order event fails.
- Catch the `ConsumerError` of the new aggregate. Else the delivery of the order stops, and the consumers after the reactor wait.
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

Handle a `ConsumerError` as in [Use](#use). With this rule, a client can also send the request again after a `ConsumerError`.

The check finds an aggregate of another class only in the same event store instance. A client can also send the ULID of an aggregate in another instance, for example of a `'per-aggregate'` class. Then two aggregates have the same ULID. Thus a consumer must erase only the data of its own aggregate type in `forget()`, as `UserProjection` does (see [Consumers](#consumers)).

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
    const expected = request.headers.get('If-Match');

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

`replay()` gives the stored events of one event store instance to consumers again, in the order of storage. Use it to make a read model again, or to give the old events to a new consumer.

```js
import { replay } from 'durable-events';
import UserProjection from './consumers/10-UserProjection.js';

const { lastSequence, events } = await replay({ consumers: [UserProjection], after: 0, limit: 5000 });
```

The options of `replay()`:

| Option | Default | Description |
|---|---|---|
| `consumers` | The consumers of `setupDurableEvents()`, without the consumers with `static replay = false` | The consumer classes to run. A class that is not in `setupDurableEvents()` is also possible. |
| `store` | `'global'` | The name of the event store instance. `replay()` reads only this instance. |
| `binding` | The `binding` of `setupDurableEvents()` | The name of the Durable Object binding. |
| `after` | `0` | `replay()` gives only the events after this sequence number. |
| `limit` | No limit | The maximum number of events for this call. |

`replay()` returns `{ lastSequence, events }`: the sequence number of the last event that the consumers got, and the number of events. If `events` is less than `limit`, the replay is complete. Else, call `replay()` again with `after: lastSequence`. One request has limited time. Thus, for many events, give a `limit`. Continue in the next request.

If a consumer throws an error, `replay()` throws a `ConsumerError` with `resumeAfter`. All consumers have the events up to this sequence number. Repair the cause. Then call `replay()` with `after: error.resumeAfter`. In `replay()`, an error of an independent consumer also stops the replay.

- `replay()` gives the events in pages of up to 1,000 events, in consumer-major order for each page.
- It runs the upcasters. It does not give the events of forgotten aggregates.
- It does not change the deliveries. The normal deliveries continue at the same time. Thus a consumer can get an older event from `replay()` after a newer event from `save()`. The version guard of `UserProjection` is correct for this case.
- In `replay()`, `event.meta.aggregateType` is the stored aggregate type. For a class with `formerNames`, it can be a former name.
- A consumer with `static replay = false` does not run. If `consumers` has such a class, `replay()` throws an error.
- For a `'per-aggregate'` class, each aggregate has its own instance. Call `replay({ store: ulid })` for each ULID that you know.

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

Each aggregate class has a default event store:

```js
export default class UserAggregateRoot extends AggregateRoot {
    static defaultStore = 'per-aggregate'; // default: 'global'
}
```

- `'global'`: one Durable Object instance keeps the events of all `'global'` aggregates. They share its limits: 10 GB of storage (then `save()` fails with `SQLITE_FULL`), approximately 70 to 170 commands each second, and one location near its first request. With consumers, one command makes 3 calls to the instance: `load()`, the store call, and one delivery report.
- `'per-aggregate'`: each aggregate has its own instance. Use this mode for many aggregates, or for users in many regions. For this mode, a sweep with `redeliver()` and one `replay()` of all events are not possible.

`static storeName` gives one instance with a name to all aggregates of a class. It replaces `defaultStore`:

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

`store(name)` returns an object with `load()`, `history()`, `start()`, `forget()`, and `redeliver()`. A name from `store()` replaces `storeName` and `defaultStore`. `save()` uses the same instance as `load()` or `start()`. Give the same name for an aggregate each time. With a different name, the aggregate looks empty.

`event.meta.store` has the name of the instance of each event. A consumer can use it to find the same instance, for example the instance of a tenant: `InvoiceAggregateRoot.store(event.meta.store)`. For a `'per-aggregate'` class, `event.meta.store` is the ULID of the aggregate. Do not give this value to `store()` of another class. Else the aggregate of that class goes into the instance of the first aggregate.

All instances of a binding share one set of names: the names of `store()` and `storeName`, `'global'`, and the ULIDs of the `'per-aggregate'` instances. For example, `store('global')` gives the `'global'` instance. Thus start each name with a prefix, for example `tenant-`.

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

CAUTION: Select the instance of each aggregate before production. The library does not move stored events to another instance.

## Errors

Each error that the library makes is a `DurableEventsError` with a `code`. Use the `code`, or `instanceof` for `ConcurrencyError` and `ConsumerError`. Two kinds of errors are not a `DurableEventsError`: an error from the network, and an error that your command or `applyEvents()` throws in `recordThat()`.

| Code | Cause | Action |
|---|---|---|
| `CONCURRENCY` | A `ConcurrencyError`. Another request stored events for the same aggregate first. | Load the aggregate again. Then run the command again, or return 409. |
| `CONSUMER_FAILED` | A `ConsumerError`. A consumer threw an error. The events are stored. | Do not run the command again. Log `error.toJSON()`. Repair the consumer. Then call `redeliver()`. |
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
| `event` | The event at which the consumer failed. For `handleAll()`, the first event of the batch. |
| `events` | The events of the failed call: one event for `handle()`, all events of the batch for `handleAll()`. |
| `failures` | One `{ consumer, cause, event }` item for each consumer that failed. Independent consumers can make more than one item. |
| `undelivered` | The metadata (`eventUlid`, `type`, `aggregateUlid`, `version`) of the events that the next delivery gives again. If only independent consumers failed, it is empty. |
| `resumeAfter` | Only from `replay()`: the sequence number for the next `replay()` call. |
| `cause` | The original error. |
| `toJSON()` | The data for a log, without payloads. |

`event`, `events`, `failures`, and the `storedEvents` of a `ConcurrencyError` are not enumerable. Thus a logger that copies the enumerable properties of an error does not copy the payloads, for example personal data.

After a `ConsumerError`, do not run the command again. The events are stored, and the aggregate has the new state. The next `save()` of the aggregate, or `redeliver()`, delivers the events again.

For another error from `save()`, for example a lost connection to the event store, the events can be stored or not:

- If `unsavedEvents` still has the events, call `save()` again on the same object. Then the event store has each event one time, and the consumers get the events.
- If you do not call `save()` again, the consumers get the stored events only at the next `save()` of the aggregate, or with `redeliver()`. The lease of the failed call can delay this for 60 seconds.

The Worker can stop at start-up with the error "the build tool changed the class names". Then set `keepNames` (Vite), or remove `"keep_names": false` (wrangler). A second message about a missing `EventStore` export comes from the same cause.

## Limits

- The payload and the metadata of one event must be 1,900,000 bytes or less together, as UTF-8 JSON.
- The new events of one `save()`, with their metadata, must be less than 32 MiB together. This is a limit of Cloudflare RPC.
- `load()` reads the events in pages. Thus the limits for one aggregate are the storage of its instance (10 GB, shared with the other aggregates of a `'global'` instance), and the time and memory of the Worker to apply all events. There are no snapshots. Thus keep each aggregate small.

On the Workers Free plan, Durable Objects can write 100,000 rows each day, and keep 5 GB in total (1 GB for each instance). After the daily limit, writes fail until 00:00 UTC.

With consumers, one `save()` of one event writes 4 rows: 2 for the event and its index, and 2 for the delivery row. Each more event in the same `save()` writes 2 rows. The first `save()` in a new instance writes 7 rows more, for the tables. Thus the Free plan allows approximately 25,000 events each day, with one event for each `save()`. These numbers are measured in local workerd.

## Monitoring

`stats()` gives three values for one event store instance:

```js
import { env } from 'cloudflare:workers';

const { databaseSize, lastSequence, pendingDeliveries } = await env.EVENT_STORE.getByName('global').stats();
```

- `databaseSize`: the size of the database in bytes. Compare it with the limit of the instance. Then you get a warning before `save()` fails with `SQLITE_FULL`.
- `lastSequence`: the sequence number of the last stored event.
- `pendingDeliveries`: the number of aggregates with a delivery that is not complete. If this number does not go back to 0, a consumer fails. Read the errors in the result of `redeliver()`.

With a jurisdiction, get the instance with `env.EVENT_STORE.jurisdiction('eu').getByName('global')`.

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
