# durable-events: syntax plan

Status: draft for review. This document gives the public syntax only. The implementation plan comes after the syntax is approved.

The model is [spatie/laravel-event-sourcing v7](https://spatie.be/docs/laravel-event-sourcing/v7/introduction), with fewer features.

## 1. Scope

| In scope | Out of scope |
|---|---|
| A Durable Object keeps the events (the event store). | Snapshots |
| Event classes with a payload | Replay tools |
| Aggregate roots with ULID identifiers | Queues and background consumers |
| An optional event store for each aggregate, for scale | Aggregate partials |
| Consumers: projectors and reactors | TypeScript (for now) |

## 2. What "sync" means

A Worker can call a Durable Object only with an async call. Thus your code has two `await` keywords: one at `retrieve()` and one at `persist()`.

All other library code is sync: event constructors, aggregate commands, `recordThat()`, and `apply` methods.

There are no queues. `persist()` stores the events, runs all consumers, and then returns. A consumer method can be sync or async. The library awaits each method before it starts the next method.

## 3. Complete example

The example has one aggregate, two events, one projector, and one reactor.

### `src/events/UserCreated.js`

```js
import { DomainEvent } from 'durable-events';

export default class UserCreated extends DomainEvent {
    constructor(email, passwordHash) {
        super();
        this.email = email;
        this.passwordHash = passwordHash;
    }
}
```

### `src/events/UserMarkedActive.js`

```js
import { DomainEvent } from 'durable-events';

// No payload. The aggregate ULID in event.meta identifies the user.
export default class UserMarkedActive extends DomainEvent {}
```

### `src/events/index.js`

```js
// The export names are the stored event names.
export { default as UserCreated } from './UserCreated.js';
export { default as UserMarkedActive } from './UserMarkedActive.js';
```

### `src/aggregates/UserAggregate.js`

```js
import { AggregateRoot } from 'durable-events';
import UserCreated from '../events/UserCreated.js';
import UserMarkedActive from '../events/UserMarkedActive.js';

export default class UserAggregate extends AggregateRoot {
    email = null;
    active = false;

    // Commands: make sure that the rules are true, then record an event.

    create(email, passwordHash) {
        if (this.email !== null) {
            throw new Error('The user exists already.');
        }

        return this.recordThat(new UserCreated(email, passwordHash));
    }

    markActive() {
        if (this.email === null) {
            throw new Error('The user does not exist.');
        }

        if (this.active) {
            return this;
        }

        return this.recordThat(new UserMarkedActive());
    }

    // Apply methods: change the state. They run on record and on retrieve.

    applyUserCreated(event) {
        this.email = event.email;
    }

    applyUserMarkedActive() {
        this.active = true;
    }
}
```

### `src/projectors/UserProjector.js`

```js
import { env } from 'cloudflare:workers';
import { Projector } from 'durable-events';

export default class UserProjector extends Projector {
    async onUserCreated(event) {
        await env.DB
            .prepare('INSERT INTO users (ulid, email, active) VALUES (?, ?, 0)')
            .bind(event.meta.aggregateUlid, event.email)
            .run();
    }

    async onUserMarkedActive(event) {
        await env.DB
            .prepare('UPDATE users SET active = 1 WHERE ulid = ?')
            .bind(event.meta.aggregateUlid)
            .run();
    }
}
```

### `src/reactors/WelcomeMailReactor.js`

```js
import { env } from 'cloudflare:workers';
import { Reactor } from 'durable-events';
import { sendWelcomeMail } from '../mail.js';

export default class WelcomeMailReactor extends Reactor {
    async onUserMarkedActive(event) {
        // Projectors run before reactors, thus the read model is up to date.
        const user = await env.DB
            .prepare('SELECT email FROM users WHERE ulid = ?')
            .bind(event.meta.aggregateUlid)
            .first();

        await sendWelcomeMail(user.email);
    }
}
```

### `src/event-sourcing.js` (setup file)

```js
import { configure } from 'durable-events';
import * as events from './events/index.js';
import UserProjector from './projectors/UserProjector.js';
import WelcomeMailReactor from './reactors/WelcomeMailReactor.js';

configure({
    binding: 'EVENT_STORE',
    events,
    projectors: [UserProjector],
    reactors: [WelcomeMailReactor],
});
```

### `src/index.js` (Worker entry)

```js
import './event-sourcing.js';
import { ulid } from 'durable-events';
import UserAggregate from './aggregates/UserAggregate.js';
import { hashPassword } from './password.js';

// The Durable Object class of the event store.
export { EventStore } from 'durable-events';

export default {
    async fetch(request) {
        const { email, password } = await request.json();
        const userUlid = ulid();
        const passwordHash = await hashPassword(password);

        const user = await UserAggregate.retrieve(userUlid);
        await user.create(email, passwordHash).markActive().persist();

        return Response.json({ ulid: userUlid }, { status: 201 });
    },
};
```

### `wrangler.jsonc`

```jsonc
{
    "name": "my-app",
    "main": "src/index.js",
    "compatibility_date": "2026-11-01",
    "durable_objects": {
        "bindings": [{ "name": "EVENT_STORE", "class_name": "EventStore" }]
    },
    "migrations": [{ "tag": "v1", "new_sqlite_classes": ["EventStore"] }],
    "d1_databases": [
        { "binding": "DB", "database_name": "my-app", "database_id": "<id>" }
    ]
}
```

## 4. Events

### 4.1 Rules for the payload

- The payload is the set of own properties that the constructor sets.
- Use only JSON values: string, number, boolean, `null`, arrays, and plain objects. The library throws an error for other values, for example `Date`, `Map`, `undefined`, or class instances. Keep a date as an ISO 8601 string.
- The constructor runs only when you record the event. On load, the library makes the object without the constructor (`Object.create()`). Thus, do not put code in the constructor that must also run on load.
- The library freezes each event. A handler cannot change an event.
- The property name `meta` is reserved.
- Do not put secrets in an event, for example a plain password. The store keeps each event for all time. Keep a hash.

### 4.2 Metadata

Each event has a read-only `meta` object. The library sets it in `recordThat()`. Thus `apply` methods and consumers can use it.

| Property | Example | Description |
|---|---|---|
| `meta.id` | `'01JBX…'` | ULID of the event |
| `meta.type` | `'UserCreated'` | Stored event name |
| `meta.aggregateType` | `'UserAggregate'` | Class name of the aggregate |
| `meta.aggregateUlid` | `'01JBW…'` | ULID of the aggregate |
| `meta.version` | `2` | Position of the event in the stream of its aggregate: 1, 2, 3, and more |
| `meta.createdAt` | `Date` | Time when `recordThat()` recorded the event |

The metadata stays apart from the payload. Thus only one property name (`meta`) is reserved. Emmett and Castore also keep the metadata apart from the payload.

### 4.3 Stored event names

The keys of the `events` object in the setup are the stored names. With `export { default as UserCreated }`, the stored name is `UserCreated`.

If you rename a class later, keep the old stored name:

```js
// src/events/index.js
export { default as UserCreated } from './UserRegistered.js';
```

The handler names also use the stored name (`applyUserCreated`, `onUserCreated`). The library does not use `constructor.name`. Thus a class rename or minification does not break the stored events.

## 5. Aggregates

### 5.1 Members

| Member | Sync or async | Description |
|---|---|---|
| `static retrieve(ulid)` | async | Loads all events of the aggregate and applies them. For a new ULID, it gives an empty aggregate with version 0. It throws an error if the value is not a valid ULID. |
| `recordThat(event)` | sync | Sets the metadata, applies the event, and adds it to the list of new events. Returns `this`. |
| `persist()` | async | Stores the new events, then runs the consumers. Returns `this`. |
| `ulid` | getter | ULID of the aggregate |
| `version` | getter | Version of the last applied event |
| `static store` | property | `'shared'` (default) or `'per-aggregate'`. Refer to section 8. |

These names are reserved in an aggregate: `retrieve`, `recordThat`, `persist`, `ulid`, `version`, and `store`.

### 5.2 Commands and state

- A command is a normal method. It makes sure that the rules are true. Then it calls `recordThat()`.
- A command must not change the state. Only `apply` methods change the state. Thus `retrieve()` builds the same state again from the events.
- `recordThat()` applies the event immediately. Thus the next command in a chain sees the new state. In `create(...).markActive()`, the `markActive()` command sees the `email` that `create()` set.
- You can read the state after `retrieve()`, for example `user.active`.

### 5.3 What `persist()` does

1. If there are no new events, `persist()` returns immediately.
2. It sends the new events and the expected version to the event store, in one call.
3. The event store starts one SQLite transaction. It makes sure that the last stored version is equal to the expected version. Then it inserts the events.
4. If the versions are not equal, the event store inserts nothing, and `persist()` throws a `ConcurrencyError`.
5. `persist()` runs the projectors, in the order of the setup list.
6. `persist()` runs the reactors, in the order of the setup list.
7. `persist()` returns the aggregate.

Projectors run before reactors. Thus a reactor can read a read model that is up to date.

## 6. Map events to consumers (no manual map)

### 6.1 The convention

The method name tells the library which event a method handles.

| Class | Method name | The library calls the method |
|---|---|---|
| Aggregate | `apply` + stored event name, for example `applyUserCreated(event)` | In `recordThat()`, and for each event in `retrieve()` |
| Projector | `on` + stored event name, for example `onUserCreated(event)` | In `persist()`, after the event store keeps the events |
| Reactor | `on` + stored event name | In `persist()`, after all projectors |

- A class gets only the events that it has a method for. Thus a consumer has no `switch` and no type check.
- If a class has no method for an event, the library skips that class for that event.
- The library makes the map from event names to methods one time, at setup. Each dispatch is one lookup in a `Map`.

The two prefixes have two meanings. `apply` changes the state of an aggregate. `on` reacts to an event that is stored. The Spatie documentation uses the same names. Spatie v7 finds handlers through PHP type hints. JavaScript has no type hints, thus the method name does this job.

### 6.2 Typo guard

At setup, the library examines the method names of each projector and reactor. If a name starts with `on` and a capital letter, and no event has that name, `configure()` throws an error:

```
UserProjector.onUserCreatd(): no event with the name "UserCreatd".
```

The library does the same examination for an aggregate and its `apply` methods, at the first `retrieve()`.

Thus a typo stops the Worker at start-up. In NestJS CQRS, a method with a typo is never called, and no error occurs.

Do not use the prefix `on` + a capital letter for helper methods in a consumer.

### 6.3 Consumer instances

The library makes one instance of each projector and reactor at setup. Thus consumers must not keep state between requests. To get bindings, import `env` from `cloudflare:workers`.

### 6.4 Why a list of events is necessary

Spatie finds projectors and reactors in folders. A Worker has no file system at run time, thus auto-discovery is not possible.

The `events` list has two jobs:

- On load, the library makes event objects from the stored names.
- The typo guard knows all valid names.

The barrel file `src/events/index.js` keeps this list to one line for each event.

## 7. Setup

### 7.1 `configure()` options

| Option | Default | Description |
|---|---|---|
| `binding` | `'EVENT_STORE'` | Name of the Durable Object binding in the Wrangler configuration |
| `events` | (required) | Object: stored name → event class |
| `projectors` | `[]` | Projector classes, in run order |
| `reactors` | `[]` | Reactor classes, in run order |

The library gets the binding through `import { env } from 'cloudflare:workers'`. Thus `retrieve()` has no `env` parameter.

### 7.2 Library exports

The public API has eight exports.

| Export | Kind | Description |
|---|---|---|
| `DomainEvent` | class | Base class for events |
| `AggregateRoot` | class | Base class for aggregates |
| `Projector` | class | Base class for projectors |
| `Reactor` | class | Base class for reactors |
| `EventStore` | class | The Durable Object. Export it from your Worker entry. |
| `configure(options)` | function | Registers the events and the consumers |
| `ulid()` | function | Makes a new ULID |
| `ConcurrencyError` | class | Error from `persist()` |

### 7.3 Folder layout

```
src/
    index.js               Worker entry. Exports EventStore.
    event-sourcing.js      Setup file. Calls configure().
    events/
        index.js           One export for each event
        UserCreated.js
        UserMarkedActive.js
    aggregates/
        UserAggregate.js
    projectors/
        UserProjector.js
    reactors/
        WelcomeMailReactor.js
wrangler.jsonc
```

## 8. Event store: shared or per aggregate

Each aggregate class selects its event store:

```js
export default class OrderAggregate extends AggregateRoot {
    static store = 'per-aggregate'; // default: 'shared'
}
```

| | `'shared'` (default) | `'per-aggregate'` |
|---|---|---|
| Durable Object instances | One for all aggregates with `'shared'` | One for each aggregate ULID |
| Cloudflare limits | About 1,000 requests each second and 10 GB, for all these aggregates together | About 1,000 requests each second and 10 GB, for each aggregate |
| Order of events | One global order | Order in one aggregate only |
| Read all events later, for example to build a new projector | Possible. All events are in one table. | Not possible from the store alone. Cloudflare cannot list Durable Object instances. You need the ULIDs from another source, for example a D1 read model. |

Each command needs two calls to the event store: `retrieve()` and `persist()`. Thus one shared store gives about 500 commands each second.

The two modes use the same Durable Object class and the same table. Only the name of the instance changes.

Start with `'shared'`. Use `'per-aggregate'` for an aggregate class with many requests or many events. Cloudflare recommends one Durable Object for each entity, not one global object ([Rules of Durable Objects](https://developers.cloudflare.com/durable-objects/best-practices/rules-of-durable-objects/)).

CAUTION: Do not change `static store` for an aggregate class that has stored events. The library does not move events. The aggregates look empty after the change.

## 9. Errors

| Error | Cause | Action |
|---|---|---|
| `ConcurrencyError` | Another request stored events for the same aggregate after your `retrieve()`. | Retrieve the aggregate and run the command again, or return HTTP 409. |
| `Error` | A programming error: an event that is not in `events`, a typo in a handler name, or a payload value that is not JSON. | Correct the code. |
| Error from a consumer | A projector or a reactor threw an error. The events are stored. | Refer to section 11, item 4. |

```js
import { ConcurrencyError } from 'durable-events';

try {
    const user = await UserAggregate.retrieve(userUlid);
    await user.markActive().persist();
} catch (error) {
    if (error instanceof ConcurrencyError) {
        return new Response('Conflict', { status: 409 });
    }

    throw error;
}
```

Workers RPC does not keep the class of an error ([RPC error handling](https://developers.cloudflare.com/workers/runtime-apis/rpc/error-handling/)). Thus the library changes the error from the event store back into a `ConcurrencyError`.

## 10. Changes to the first draft

| # | First draft | Problem | New syntax |
|---|---|---|---|
| 1 | `class UserCreated extends Event` | `Event` is a global class in the Workers runtime. Without an import, the class extends the runtime `Event`. | `extends DomainEvent`, from `durable-events` |
| 2 | `this.email = email` with no `super()` | A subclass constructor must call `super()` before it uses `this`. If not, JavaScript throws a `ReferenceError`. | Call `super()` first. |
| 3 | `password` in the event | The store keeps each event for all time. | `passwordHash` |
| 4 | No state and no `apply` methods in the aggregate | The aggregate cannot apply rules, for example "create a user one time only". | State and `apply<EventName>()` methods |
| 5 | `markActive(email)` | The parameter is not used. | `markActive()` |
| 6 | `load()` and `save()` | Not an error. Spatie uses other names. | `retrieve()` and `persist()` |
| 7 | `load(...).create(...).save()` with no `await` | Calls to a Durable Object are async. | `await` at `retrieve()` and at `persist()` |
| 8 | `event.ulid()` | It is not clear if this is the ULID of the event or of the aggregate. | `event.meta.aggregateUlid` and `event.meta.id` |
| 9 | `switch (event.constructor.name)` in `handle()` | This is a manual map. A class rename breaks it. | `on<EventName>()` methods |
| 10 | TODO: make sure that the event is an `Event` | Not necessary. | The library calls a handler only with a registered event. |
| 11 | One `EventConsumer` class | There is no order between read models and side effects. | `Projector` and `Reactor`. Projectors run first. |

## 11. Things that you can miss

1. **Concurrency.** Two requests can change the same aggregate at the same time. The version check in `persist()` stops the second request. Spatie, Emmett, Castore, and Ocoda all do this check.
2. **Stable event names.** The store keeps each event for all time. A class rename must not change the stored name. Refer to section 4.3.
3. **Payload changes in the future.** There is no upcaster. Add new fields only, and give each new field a default value in the `apply` and `on` methods. Do not rename or remove a field. For a large change, make a new event class.
4. **A consumer error after the events are stored.** There is no queue and no replay. Thus a failed projector leaves the read model out of date, and there is no automatic repair. The same occurs if the Worker stops after the store call and before the consumers finish. To decrease this risk:
   - Make projectors idempotent, for example with `INSERT ... ON CONFLICT DO UPDATE`.
   - Log the event ID (`meta.id`) of each failure.
   - Keep `'shared'` as the default store. Then a small replay function is easy to add later.
5. **Personal data.** Events are permanent. You cannot delete an email address from an event. Keep personal data in events to a minimum.
6. **Tests.** A small in-memory event store lets you test aggregates without a Durable Object. A Spatie-style test API is a possible later addition: `UserAggregate.fake(ulid).given([...]).when(...).assertRecorded([...])`. For integration tests, use the Cloudflare Vitest integration.
7. **Custom metadata.** An audit trail often needs the user that started the action, or a request ID. A possible later addition: `recordThat(event, { actorUlid })`, kept in `event.meta.custom`.

## 12. What other libraries do

| Library | Event-to-handler map | What this plan copies | Source |
|---|---|---|---|
| Spatie v7 (PHP) | PHP type hints. The method name is free. The documentation shows `applyX` and `onX`. | `retrieve`, `recordThat`, `persist`. Apply on record. Version check (`CouldNotPersistAggregate`). Stored-name aliases (`event_class_map`). Projectors before reactors. | [docs](https://spatie.be/docs/laravel-event-sourcing/v7/using-aggregates/writing-your-first-aggregate), [code](https://github.com/spatie/laravel-event-sourcing) |
| NestJS CQRS | `'on' + event.constructor.name` in the aggregate. A missing handler is skipped silently. | The method-name convention. Not copied: silent typos, and the class name as the stored name. | [code](https://github.com/nestjs/cqrs/blob/master/src/mixins/with-aggregate-root.mixin.ts) |
| Emmett | Plain objects `{ type, data, metadata }` and a `switch` in an `evolve()` function | Metadata apart from the payload. Expected version on append. | [repo](https://github.com/event-driven-io/emmett) |
| Emmett Durable Objects sample | The command logic runs inside the Durable Object. Projections are in the same SQLite transaction. | Not copied. This is the "no await inside" model, which you did not select. | [sample](https://github.com/event-driven-io/emmett/blob/main/samples/cloudflare/durable-objects/README.md) |
| Castore | `{ aggregateId, version, type, timestamp, payload, metadata }` and a `switch` reducer | The shape of the metadata | [repo](https://github.com/castore-dev/castore) |
| @ocoda/event-sourcing | `@Event('account-opened')` sets a stored name apart from the class name. A missing handler throws an error by default. | Stable stored names. A strict check by default. | [repo](https://github.com/ocoda/event-sourcing) |
| Event sourcing on Cloudflare (Kieran Gray) | One Durable Object for each aggregate. Sync projectors in Durable Object SQLite. D1 for read models across aggregates. | The warnings: each `await` lets another command run between steps, the 10 GB and 1,000 requests each second limits, and the gap between the store call and the side effects. | [article](https://kgdev.me/posts/event-sourcing-cloudflare/) |

## 13. Decisions for you

| # | Question | Recommendation | Alternative |
|---|---|---|---|
| 1 | Name of the base class for events | `DomainEvent` | `Event`, imported. It hides the global `Event`. |
| 2 | Payload style | Constructor with positional parameters, as in your draft | One object, `new UserCreated({ email, passwordHash })`, and no constructor in the class |
| 3 | Access to metadata | `event.meta.aggregateUlid` | Spatie-style methods, `event.aggregateUlid()`. Each method name is then reserved. |
| 4 | Handler prefixes | `apply` for aggregates, `on` for consumers | `on` for all classes |
| 5 | Default event store | `'shared'` | `'per-aggregate'` |
| 6 | List of events | Barrel file, `import * as events` | Array, `[UserCreated, UserMarkedActive]`. The stored name is then `constructor.name`. |

## 14. Points for the implementation plan

- The behavior when a consumer throws an error: stop at the first error (recommended), or run all consumers and then throw one `AggregateError`.
- The RPC methods of the `EventStore` Durable Object, for example `load(aggregateUlid)` and `append(aggregateUlid, expectedVersion, events)`.
- The SQLite schema. A draft:

  ```sql
  CREATE TABLE events (
      sequence       INTEGER PRIMARY KEY AUTOINCREMENT,
      id             TEXT NOT NULL UNIQUE,  -- ULID of the event
      aggregate_type TEXT NOT NULL,
      aggregate_ulid TEXT NOT NULL,
      version        INTEGER NOT NULL,
      type           TEXT NOT NULL,         -- stored event name
      payload        TEXT NOT NULL,         -- JSON
      created_at     TEXT NOT NULL,         -- ISO 8601
      UNIQUE (aggregate_ulid, version)
  );
  ```

- The ULID library: `ulid` 3.x with `monotonicFactory()`. It uses `crypto.getRandomValues()`, which Workers supports.
- The limits of Durable Object SQLite: 2 MB for each row and 100 KB for each SQL statement. `persist()` must split a large batch of events.
- A guard in `retrieve()`: throw an error if the stored aggregate type is not equal to the class.
- The package format: ES modules only, with `cloudflare:workers` as the only runtime import.
