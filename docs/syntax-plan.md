# durable-events: syntax plan

> **Note:** The [README](../README.md) is the reference for the current version. This file records the design decisions and their history. Version 0.3.0 changed some decisions:
>
> - The delivery uses a lease, and it delivers each event at least one time.
> - `replay()` gives the stored events to consumers again.
> - The consumers run in consumer-major order.
> - Apply what you store: `recordThat()` applies a frozen copy, made from the JSON payload.
>
> After version 0.3.0, `configure()` has the new name `setupDurableEvents()`. This file keeps the old name.
>
> [CHANGELOG.md](../CHANGELOG.md) lists all changes. Section 13 lists the statements of this plan that version 0.3.0 changed.
>
> Version 0.4.0 changes more decisions. This file does not describe them in the sections below:
>
> - The `'per-aggregate'` mode and `static defaultStore` are removed (decision 6 of section 12). The default instance is `'global'`, or the `store` of `setupDurableEvents()`. `static storeName` and `store(name)` stay.
> - `static independent` is removed. If a consumer fails, the other consumers continue, and the failed consumer catches up later.
> - `replay()` has filters. `rebuild()` makes the read model of one consumer again, with a pause of its live deliveries.
>
> Version 0.5.0 changes more decisions. This file does not describe them in the sections below:
>
> - `rebuild()` is removed.
> - The `replay()` filters are removed. `replay()` has only the options `consumers`, `store`, `binding`, `after`, and `limit`.
> - The catch-up for each consumer is removed. If a consumer fails, the delivery stops for all consumers. The next `save()` or `redeliver()` gives the events again to all consumers.
> - The errors for `static independent` and `static defaultStore` are removed. The library ignores these fields.
>
> The unreleased version after 0.5.0 changes one more decision:
>
> - `forget()` is removed, also the consumer method `forget()` and the table `forgotten`. The library cannot change or erase a stored event. The project that uses the library decides how it handles personal data.

Status: approved. Version 0.3.0 of the library in `src/` implements this plan, with the changes of section 13. Section 12 shows the decisions, and section 13 shows what is implemented.

This library follows [spatie/laravel-event-sourcing v7](https://spatie.be/docs/laravel-event-sourcing/v7/introduction), but it has fewer features.

## Your initial syntax and this draft

This draft keeps your initial syntax where it runs in JavaScript. The table shows each difference and the reason for it.

| Your initial syntax | This draft | Reason |
|---|---|---|
| `class UserCreated extends Event` with a constructor and no `super()` | `class UserCreated` with the same constructor | Your form throws a `ReferenceError` at `new UserCreated(...)`. Section 4.1 gives three correct forms. |
| `UserAggregateRoot` with `recordThat()` | Kept | |
| `markActive(email)` | `markActive()` | The parameter was not used. |
| No state in the aggregate | State and one `applyEvents(event)` method with `switch (event.constructor)` | Your request. Without state, the aggregate cannot apply a rule, for example "create a user one time only". |
| `UserProjection extends EventConsumer` with `handle(event)`, `switch (event.constructor.name)`, and a planned "is this an event?" check | `handle(event)` with `switch (event.constructor)`, without the check | `handle()` gets only events that the library recorded (section 6.1). The class in the `switch` is your decision 5 (section 6.4). |
| `event.ulid()` | `event.meta.aggregateUlid` | It was not clear if `ulid()` is the ULID of the event or of the aggregate. Section 4.3. |
| `UserAggregateRoot.load(ulid).create(...).markActive().save()` | `const user = await UserAggregateRoot.load(ulid);` then `await user.create(...).markActive().save();` | `load()` is async. Section 2 gives the options. |
| Not shown | A setup file with `configure()` | The library must know the event classes and the consumers. Section 7. |
| Not shown | `export { EventStore }` in the Worker entry, and a binding and a `new_sqlite_classes` migration in `wrangler.jsonc` | Cloudflare needs all three for a SQLite Durable Object. Sections 3 and 8. |

Draft 1 used `retrieve()`, `persist()`, one method for each event, `Projector`, `Reactor`, and a manual list of events. This draft removes all of them.

## 1. Scope

| In scope | Out of scope |
|---|---|
| A SQLite-backed Durable Object stores the events (the event store). | Snapshots |
| Event classes with a payload | Replay tools |
| Aggregate roots with ULID identifiers | Queues and background consumers |
| An optional event store for each aggregate, for scale | Aggregate partials |
| Event consumers | TypeScript (for now) |

## 2. What "sync" means

A Worker can call a Durable Object only with an async call. Thus a command has two `await` keywords for the library: one at `load()` and one at `save()`.

All other calls in a command are sync: your event constructors, your aggregate commands, your `applyEvents()` method, and `recordThat()`. If `applyEvents()` returns a promise, the library throws an error.

There are no queues. `save()` stores the events, runs all consumers, and then returns. A `handle()` method can be sync or async. The library awaits each `handle()` call before it starts the next one.

Your initial chain `UserAggregateRoot.load(ulid).create(...).markActive().save()` cannot run as written. `load()` returns a promise, and a promise has no `create()` method. There are three options:

| Option | Syntax | Result |
|---|---|---|
| A. Two statements (your decision) | `const user = await UserAggregateRoot.load(ulid);` then `await user.create(...).markActive().save();` | Clear. You can read the state between the two statements. |
| B. One statement | `await (await UserAggregateRoot.load(ulid)).create(...).markActive().save();` | Correct, but hard to read. |
| C. Deferred load | `await UserAggregateRoot.load(ulid).create(...).markActive().save();` | Your exact chain. `load()` returns at once and records the command calls. `save()` loads the events, runs the commands, and stores the result. An error from a command, for example "The user exists already.", appears only at `save()`. Before `save()`, the state fields have only their initial values. The library needs a JavaScript `Proxy` for this. The `Proxy` must not record `then`, so that option A also works. |

## 3. Complete example

### `src/events/UserCreated.js`

```js
export default class UserCreated {
    constructor(email, passwordHash) {
        this.email = email;
        this.passwordHash = passwordHash;
    }
}
```

### `src/events/UserMarkedActive.js`

```js
// No payload. event.meta.aggregateUlid identifies the user.
export default class UserMarkedActive {}
```

### `src/aggregates/UserAggregateRoot.js`

```js
import { AggregateRoot } from 'durable-events';
import UserCreated from '../events/UserCreated.js';
import UserMarkedActive from '../events/UserMarkedActive.js';

export default class UserAggregateRoot extends AggregateRoot {
    email = null;
    active = false;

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

### `src/consumers/UserProjection.js`

```js
import { env } from 'cloudflare:workers';
import { EventConsumer } from 'durable-events';
import UserCreated from '../events/UserCreated.js';
import UserMarkedActive from '../events/UserMarkedActive.js';

export default class UserProjection extends EventConsumer {
    async handle(event) {
        const ulid = event.meta.aggregateUlid;

        switch (event.constructor) {
            case UserCreated:
                // Safe to run again for the same event (section 10, item 4).
                await env.DB
                    .prepare('INSERT INTO users (ulid, email, active) VALUES (?, ?, 0) ON CONFLICT (ulid) DO UPDATE SET email = excluded.email')
                    .bind(ulid, event.email)
                    .run();
                break;

            case UserMarkedActive:
                await env.DB
                    .prepare('UPDATE users SET active = 1 WHERE ulid = ?')
                    .bind(ulid)
                    .run();
                break;
        }
    }
}
```

The `users` table is part of your application, not of the library. For example:

```sql
CREATE TABLE users (ulid TEXT PRIMARY KEY, email TEXT NOT NULL, active INTEGER NOT NULL);
```

### `src/event-sourcing.js` (setup file)

Your decision: Vite (form 1 in section 7). There is no list of files.

```js
import { configure } from 'durable-events';

configure({
    events: import.meta.glob('./events/*.js', { eager: true, import: 'default' }),
    consumers: import.meta.glob('./consumers/*.js', { eager: true, import: 'default' }),
});
```

### `src/index.js` (Worker entry)

`hashPassword()` is your own code, for example PBKDF2 with the Web Crypto API.

```js
import './event-sourcing.js';
import { ulid } from 'durable-events';
import UserAggregateRoot from './aggregates/UserAggregateRoot.js';
import { hashPassword } from './password.js';

// The Durable Object class of the event store.
export { EventStore } from 'durable-events';

export default {
    async fetch(request) {
        const { email, password } = await request.json();
        const userUlid = ulid();
        const passwordHash = await hashPassword(password);

        const user = await UserAggregateRoot.load(userUlid);
        await user.create(email, passwordHash).markActive().save();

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

### `vite.config.js`

Build with `vite build`, and deploy with `wrangler deploy` (section 7.2).

```js
import { defineConfig } from 'vite';
import { cloudflare } from '@cloudflare/vite-plugin';

export default defineConfig({
    plugins: [cloudflare()],
    build: {
        // Keeps the class names. Section 7.4 gives the reason.
        rolldownOptions: { output: { keepNames: true } },
    },
});
```

## 4. Events

### 4.1 Why `super()`

`super()` is a JavaScript rule, not a library rule. A constructor of a subclass must call `super()` before it uses `this` and before it returns. Your initial syntax, `class UserCreated extends Event { constructor(email) { this.email = email; } }`, thus throws this error at `new UserCreated(...)`:

```
ReferenceError: Must call super constructor in derived class before accessing 'this' or returning from derived constructor
```

PHP has no such rule. Thus Spatie events do not need it.

There are three correct forms:

| Form | Syntax | Result |
|---|---|---|
| A. Base class | `class UserCreated extends Event { constructor(email) { super(); this.email = email; } }` | One more line in each event with a payload. |
| B. Plain class (your decision) | `class UserCreated { constructor(email) { this.email = email; } }` | No `super()`, no import. |
| C. Base class, no constructor | `class UserCreated extends Event {}` and `new UserCreated({ email, passwordHash })` | No `super()`. The base constructor copies the object. The arguments have names, not positions. |

In forms A and C, `Event` is also a global class in Workers. If the import is missing, the class extends the runtime `Event`:

- In form A, `super()` throws `TypeError: Failed to construct 'Event'`. The error does not tell you that the import is missing.
- In form C, no error occurs, and the event has no payload.

Form B, your decision, has no base class. Thus this problem does not occur, and the library exports no `Event` class (section 9).

Form B works because the library does not need a base class to identify an event. Each class in the `events` folder is an event (section 7). The library adds the metadata to the object itself (section 4.3).

### 4.2 Rules for the payload

- The payload is the set of own properties that the constructor sets.
- Use only JSON values: string, number, boolean, `null`, arrays, and plain objects. A date is an ISO 8601 string.
- `recordThat()` checks the payload. If a value is not a JSON value, it throws an error. Examples: `Date`, `Map`, `undefined`, `NaN`, `Infinity`, a `bigint`, a function, or a class instance.
- The constructor runs only when your code makes the event with `new`. On load, the library makes the object without the constructor (`Object.create()`). Thus, if code must also run on load, do not put that code in the constructor.
- Do not use private fields (`#name`) in an event. An object from `Object.create()` does not have them.
- The library freezes each event, and each array and object in its payload. A consumer cannot change an event.
- The library reserves the property name `meta`.
- Do not put a secret in an event, for example a password, a password hash, or a token. The event store keeps each event permanently. (An earlier version of this rule put a password hash in the event. Version 0.3.0 changed it.)

### 4.3 Metadata

In `recordThat()` and in `load()`, the library adds a read-only `meta` property to each event. The property is not enumerable. Thus it is not part of the payload.

| Property | Example | Description |
|---|---|---|
| `meta.eventUlid` | `'01JBX…'` | ULID of the event |
| `meta.type` | `'UserCreated'` | Current class name of the event. For a stored event with a former class name, it is the new name. |
| `meta.aggregateType` | `'UserAggregateRoot'` | Class name of the aggregate |
| `meta.aggregateUlid` | `'01JBW…'` | ULID of the aggregate |
| `meta.store` | `'global'` | Name of the event store instance (after version 0.3.0) |
| `meta.version` | `2` | Position of the event among the events of its aggregate. The first event has version 1. |
| `meta.createdAt` | `'2026-11-02T10:24:28.054Z'` | Time of `recordThat()`, in ISO 8601 and UTC |
| `meta.custom` | `{ actorUlid: '01JBV…' }` | The metadata of `withMetadata()`, or an empty object (after version 0.3.0) |

In Workers, the clock does not move during code that does no I/O. Thus all events of one request can have the same `createdAt`. Use `meta.version` for the order of events.

### 4.4 Files and names

The rules for the `src/events/` folder:

- Each file has one class, as its default export: `export default class UserCreated`.
- The class name is the same as the file name.
- The folder has no other files and no subfolders.

The class name also identifies the event in three other places:

- The `type` column in the event store.
- `meta.type`.
- The `case` labels in `applyEvents()` and `handle()`, if you use form A of section 6.4.

The library checks that each class name is the same as its file name. If the names are not the same, the library throws an error. This check also finds class names that a minifier changed (section 7.4).

The event store also keeps the class name of each aggregate (`aggregate_type`).

If you rename an event class or an aggregate class, add the old name to `static formerNames` of the class. The stored events keep the old name, and `load()` uses `formerNames` to find the class. For event classes, this needs the Vite globs (form 1).

### 4.5 Upcasters

The stored events never change. If the payload of an event class changes, add an upcaster to the class:

```js
export default class UserCreated {
    // Each function changes a stored payload by one version.
    // Add new functions only at the end. Do not remove or reorder them.
    static upcasters = [
        (payload) => ({ locale: 'en', ...payload }),                     // version 1 to 2
        ({ email, ...payload }) => ({ emailAddress: email, ...payload }), // version 2 to 3
    ];
}
```

- The current version of a class is the number of its upcasters plus 1. There is no version number to change by hand.
- `recordThat()` stores the current version with each event, in the `schema_version` column.
- Before `load()` makes the event object, it runs only the steps that the stored version does not have. Thus `applyEvents()` always gets the current shape.
- Consumers get only new events, thus they never see an old shape.
- An upcaster must be sync, and it must return a plain object with JSON values. The library gives the event a copy of the result.
- Put `...payload` last. Then a value that the stored event has already wins, and a step is correct also for an event that has the new shape already.
- `upcasters` and `formerNames` belong to the class itself. A subclass does not get them.
- If a stored version is higher than the current version, `load()` throws an error. This occurs if someone removed an upcaster.

This design follows the research of section 11: all libraries upcast on read, and none changes the stored events.

## 5. Aggregates

### 5.1 Members

| Member | Sync or async | Description |
|---|---|---|
| `static load(ulid)` | async | Loads all events of the aggregate and calls `applyEvents()` for each event. For a new ULID, it returns an empty aggregate with version 0. |
| `recordThat(event)` | sync | Adds the metadata, calls `applyEvents()`, and adds the event to the list of new events. Returns `this`. |
| `save()` | async | Stores the new events, then runs the consumers. Returns `this`. |
| `applyEvents(event)` | sync | You write this method. It changes the state for one event. |
| `ulid` | getter | ULID of the aggregate |
| `version` | getter | Version of the last applied event |
| `static defaultStore` | property | `'global'` (default) or `'per-aggregate'`. See section 8.1. |
| `static store(name)` | sync | Returns an object with a `load()` method that uses the event store instance with this name. See section 8.1. |
| `static binding` | property | Name of the Durable Object binding for this class. The default is the `binding` option of `configure()`. See section 8.1. |

The library reserves these names in an aggregate: `load`, `recordThat`, `save`, `applyEvents`, `ulid`, `version`, `defaultStore`, `store`, `binding`, and `formerNames`. In an event class, the payload must not use the property name `meta`, and the static properties `upcasters` and `formerNames` have a special meaning.

The method gets one event. Thus `applyEvent` (singular) is a more exact name. This draft keeps your name, `applyEvents`.

`load()` accepts only a valid ULID: 26 characters, capital Crockford base32 letters and digits, and a first character from 0 to 7. The library does not change the case. If the value is not valid, `load()` throws an error.

For a new ULID, `load()` still calls the event store one time, and it reads 0 rows. This keeps one syntax for new and existing aggregates, as in your initial syntax. This call stores nothing. Only the first `save()` makes the table.

### 5.2 Rules for an aggregate

- Make an aggregate only with `load()`. Do not use `new UserAggregateRoot()`.
- Do not give an aggregate a constructor with parameters. `load()` makes the object with `new this()`. Then it calls `applyEvents()` for each event. Thus your field values (`email = null`) are set before the events are applied.
- Only `applyEvents()` changes the state. A command must not change the state directly. Thus `load()` builds the same state again from the events.
- `recordThat()` calls `applyEvents()` immediately. Thus the next command in a chain sees the new state. In `create(...).markActive()`, the `markActive()` command sees the `email` that `create()` set.
- If `applyEvents()` has no `case` for an event, the event changes nothing. This behavior is correct for an event that does not change the state.
- Each `case` label is an event class (form B, section 6.4). ESLint (`no-undef`) finds a typo in a label.

The alternative is the class name as a string: `switch (event.constructor.name) { case 'UserCreated': ... }`. Section 6.4 compares the two forms.

### 5.3 What `save()` does

1. If there are no new events, `save()` returns immediately.
2. `save()` checks the size of each event (section 8.7). In form 2, it also loads the class of each new event through the `events` function and checks the class name (section 7.3). If a check fails, `save()` throws an error and stores nothing.
3. It sends all new events and the expected version to the event store, in one call.
4. The event store starts one SQLite transaction. It compares the last stored version with the expected version. If they are equal, it inserts the events.
5. If the versions are not equal, the event store compares each stored event after the expected version with the event at the same place in the batch. If they are the same, for example after a retry, it inserts only the rest of the batch. Else it inserts nothing, and it returns `storedCount`: the number of events at the start of the batch that it has already. `save()` then throws a `ConcurrencyError` with these events in `error.storedEvents`. The other new events stay in the aggregate.
6. If the event store inserted the events, the aggregate clears its list of new events.
7. If `save()` gets the delivery lease of the aggregate, it delivers the new events, and the events that other calls stored in the meantime, in version order. Each consumer, in run order (section 6.2), gets all events of a batch before the next consumer gets them. If another call holds the lease, that call delivers the events.
8. `save()` returns the aggregate.

If a consumer throws an error in step 7, the delivery stops. The later consumers do not get the batch, and the next `save()` of the aggregate, or `redeliver()`, delivers it again. `save()` then throws a `ConsumerError`:

- `error.cause` is the original error.
- `error.event` is the event.
- `error.consumer` is the class name of the consumer.

The events stay stored. Do not run the command again: the aggregate has the new state already. Log `error.event.meta.eventUlid`.

```js
import { ConcurrencyError, ConsumerError } from 'durable-events';

try {
    const user = await UserAggregateRoot.load(userUlid);
    await user.markActive().save();
} catch (error) {
    if (error instanceof ConcurrencyError) {
        // Nothing is stored. Load the aggregate and run the command again, or return 409.
        return new Response('Conflict', { status: 409 });
    }

    if (error instanceof ConsumerError) {
        // The events are stored. A read model is out of date.
        console.error(error.consumer, error.event.meta.eventUlid, error.cause);
        return new Response('Accepted', { status: 202 });
    }

    throw error;
}
```

## 6. Event consumers

### 6.1 `handle(event)`

- Each consumer extends `EventConsumer` and has one method: `handle(event)`.
- Each consumer gets all new events that `save()` stored. If `handle()` has no `case` for an event, the consumer ignores that event.
- `handle()` gets only events that the library recorded. Thus the check "is this an event?" from your initial syntax is not necessary.
- At start-up, the library checks that each consumer extends `EventConsumer`. Thus a wrong file in the `consumers` folder causes a clear error at start-up.
- The library makes one instance of each consumer at start-up. Thus a consumer must not keep state between requests, and its constructor must not do I/O. To get bindings, import `env` from `cloudflare:workers`.

### 6.2 Run order

- If `consumers` is an array, the consumers run in the order of the array. This works in both forms.
- If `consumers` is a Vite glob object, the consumers run in the order of their file paths. `configure()` sorts the paths by character code: digits, then capital letters, then small letters.

Put consumers with side effects, for example an email, after the consumers that write read models. If the order matters and you use Vite, give an array.

### 6.3 Projectors and reactors: the evaluation

In Spatie, the two types have three differences:

| | Projector | Reactor |
|---|---|---|
| Job | Writes a read model | Does a side effect, for example an email |
| On replay | Runs again | Does not run |
| Run order | First | After all projectors |

This library has no replay. Thus two differences stay: the job and the run order. One `EventConsumer` type is simpler, and you control the order (section 6.2).

The run order matters if a consumer fails. A side effect that ran already, for example an email, stays. Thus put consumers with side effects last.

If you add replay later, the library must know which consumers it can run again. In that case, a static property is enough, for example `static replay = false`.

### 6.4 Compare: class name or class in the `switch`

Your decision: form B. Section 3 uses it. The two forms work the same way in `applyEvents()` and in `handle()`. The examples show the consumer of section 3.

Form A, the class name as a string. Your initial syntax used this form.

```js
import { env } from 'cloudflare:workers';
import { EventConsumer } from 'durable-events';

export default class UserProjection extends EventConsumer {
    async handle(event) {
        const ulid = event.meta.aggregateUlid;

        switch (event.constructor.name) {
            case 'UserCreated':
                await env.DB
                    .prepare('INSERT INTO users (ulid, email, active) VALUES (?, ?, 0) ON CONFLICT (ulid) DO UPDATE SET email = excluded.email')
                    .bind(ulid, event.email)
                    .run();
                break;

            case 'UserMarkedActive':
                await env.DB
                    .prepare('UPDATE users SET active = 1 WHERE ulid = ?')
                    .bind(ulid)
                    .run();
                break;
        }
    }
}
```

Form B, the class itself:

```js
import { env } from 'cloudflare:workers';
import { EventConsumer } from 'durable-events';
import UserCreated from '../events/UserCreated.js';
import UserMarkedActive from '../events/UserMarkedActive.js';

export default class UserProjection extends EventConsumer {
    async handle(event) {
        const ulid = event.meta.aggregateUlid;

        switch (event.constructor) {
            case UserCreated:
                await env.DB
                    .prepare('INSERT INTO users (ulid, email, active) VALUES (?, ?, 0) ON CONFLICT (ulid) DO UPDATE SET email = excluded.email')
                    .bind(ulid, event.email)
                    .run();
                break;

            case UserMarkedActive:
                await env.DB
                    .prepare('UPDATE users SET active = 1 WHERE ulid = ?')
                    .bind(ulid)
                    .run();
                break;
        }
    }
}
```

The only differences are the two imports and the `switch` line with its labels. In an aggregate, form B needs no new imports, because the aggregate imports its events already for `recordThat()`.

| Situation | Form A: `'UserCreated'` | Form B: `UserCreated` |
|---|---|---|
| Imports in a consumer | None | One import for each event that the consumer handles |
| A typo in a label, for example `UserCreatd` | No error. The label never matches. In a consumer, the read model does not get the data. In an aggregate, a later command can throw a wrong business error. ESLint does not find the typo. | ESLint (`no-undef`) finds each typo. Vite does not find it. At run time, a `ReferenceError` occurs if no earlier label matched. In a consumer, `save()` then throws a `ConsumerError`, after the events are stored. In an aggregate, the command throws, and nothing is stored. |
| You delete an event file, and a consumer still uses the event | No error. The label never matches. | `vite build` fails with `UNRESOLVED_IMPORT`. `vite dev` fails at start-up. |
| Find each consumer of an event | Text search for `'UserCreated'` | "Find references" in the editor |
| Rename an event class in the editor | The editor does not change the strings. | The editor changes the imports and the labels. In both forms, a rename breaks the stored events (section 4.4). |
| A minifier changes the class names | No difference. In both forms, the library stops the Worker at start-up (section 7.4). | |
| Read the code | The label is the same text as the `type` column in the event store and in logs. | The label is the class, with a link to its file in the editor. |

My recommendation is form B, with the ESLint rule `no-undef`. Then the editor finds typos, and `vite build` finds removed events, before production. The cost is one import line for each event in a consumer.

The tests confirmed the rows about typos, deleted files, and minification, in `vite dev` and `vite build`. The rows about the editor are not tested.

## 7. Discovery of event classes

Your decision: Vite globs (form 1). With form 1, you need no list of events and no list of consumers. The tests in section 7.2 confirm this. The cost: each build must use Vite, also in continuous integration (CI). The library also supports form 2, for projects without Vite.

### 7.1 Why the library needs the event classes

The `src/events/index.js` file of draft 1 was not a map from events to consumers. It had a different job.

The event store keeps an event as text: a name (`'UserCreated'`) and a JSON payload. On `load()`, the library must make a `UserCreated` object again. `event.constructor.name` works in `applyEvents()` only after the library makes this object. Thus the library needs a map from each name to its class.

At run time, a Worker sees only the modules in its bundle. The bundler adds only the files that the code imports. Thus some code must import each event class. There are three ways to do this:

| Way | Build tool | Event list | Consumer list |
|---|---|---|---|
| Manual imports (draft 1) | Any | Yes, one line for each event | Yes |
| Form 1: `import.meta.glob()` | Vite only | No | No (optional array, section 6.2) |
| Form 2: `import()` with a template string | Wrangler (tested). The Vite documentation also lists this syntax (not tested). | No | Yes, one line for each consumer |

### 7.2 Form 1: Vite globs

```js
events: import.meta.glob('./events/*.js', { eager: true, import: 'default' }),
```

Vite replaces this call at build time with imports of all matching files. The result is an object: file path → default export.

Tested results (Vite 8.3.5, @cloudflare/vite-plugin 1.67.0):

- It works in `vite dev`, in `vite build`, in `vite preview`, and in Vitest with `@cloudflare/vitest-plugin`.
- The example of section 3, with the SQLite event store, works in `vite dev`.
- In `vite dev`, a new file in the folder is available on the next request, without a restart.
- Vite sorts the keys by file path.
- To deploy, run `vite build`. Then run `wrangler deploy`. Wrangler reads the configuration that Vite writes to `dist/`.

Limits:

- `import.meta.glob()` is a Vite function. Wrangler does not change it and does not show an error at build time. At run time, the call throws a `TypeError`. Thus form 1 needs Vite for each build.
- Vite is a second build tool. Your project gets one more configuration file and one more dependency.

### 7.3 Form 2: a template string

Your project uses form 1. The library supports form 2 for projects without Vite.

```js
events: (name) => import(`./events/${name}.js`),
```

The function gets an event name and returns the module of that event. The library uses the default export of the module.

The esbuild bundler of wrangler finds all files that match `./events/**/*.js` at build time and adds them to the bundle. This includes subfolders. At run time, the library loads a class by its stored name.

Tested results (wrangler 4.156.1, esbuild 0.28.2):

- The bundle has all files from the `events` folder.
- The example of section 3 works in `wrangler dev`.
- For a missing file, the error is `Module not found in bundle: ./events/Nope.js`.

Limits:

- This form loads one file for each known name. It cannot list all files. Thus it does not work for consumers, and form 2 has a short list of consumers.
- The function returns a promise, and `recordThat()` is sync. Thus `recordThat()` cannot check the class. Before `save()` stores an event, it loads the class through the same function and checks it. Thus the event store cannot get an event that `load()` cannot find later.
- For a name that is not in the bundle, the esbuild helper throws the error immediately, not through the promise. Thus the library calls the function inside an `async` function.

### 7.4 Minification and class names

`event.constructor.name` must give the real class name. A minifier can change class names. Tested results:

| Build | Class names |
|---|---|
| Wrangler, default | Kept |
| Wrangler, `"minify": true` | Kept, because `keep_names` is `true` by default |
| Wrangler, `"minify": true` and `"keep_names": false` | Changed, for example to `f`. The names depend on the rest of the bundle, and they can change after a code change. |
| Vite, default | Kept. The Worker build is not minified. |
| Vite, `build.minify: true` | Changed, for example to `t` |
| Vite, `build.minify: true` and `build.rolldownOptions.output.keepNames: true` | Kept |

Without `keepNames`, Vite can also rename a class if two modules use the same name. This is a known bundler behavior. The tests did not cover it. Thus the Vite configuration in section 3 always sets `keepNames: true`.

CAUTION: Do not set `"keep_names": false` in wrangler. In Vite, always set `keepNames: true`. Changed class names break the event names.

Two checks find changed class names before the event store gets an event:

1. At start-up, `configure()` compares the name of its own class `EventConsumer` with the real name: `EventConsumer.name` with `'EventConsumer'`. The library is in the same bundle as your code. Thus, if a minifier changed all class names, it also changed these names. This check works in both forms. If it fails, the Worker does not start.
2. The check of section 4.4 compares each event class name with its file name. In form 1, it runs at start-up. In form 2, it runs in `save()`.

Check 1 does not find one class that the bundler renamed because two modules use the same name. Check 2 finds this case, but for event classes only. Thus always keep the class names (the CAUTION above).

### 7.5 Decision

- Your project uses form 1 (Vite globs).
- The library itself does not depend on Vite. The `events` option accepts a glob object or a function. The `consumers` option accepts a glob object or an array.
- A project without Vite uses form 2. It then keeps one short list: the consumers.

## 8. Event store

### 8.1 Select the event store of an aggregate

"Another event store" can mean three things:

1. Another instance of the same Durable Object, with `static defaultStore` or with `store(name)`. The rest of this section explains it.
2. Another Durable Object binding, with `static binding = 'ORDER_EVENTS'`. Use this if one aggregate class must have its own Durable Object class. The binding must use a different class name. For example, add `export class OrderEventStore extends EventStore {}` to your Worker entry, with its own `new_sqlite_classes` migration. Two bindings with the same class name use the same instances.
3. Another kind of store, for example an in-memory store for tests. The library does not have one. For a unit test of an aggregate, `fromHistory()` needs no event store (version 0.3.0).

```js
export default class OrderAggregateRoot extends AggregateRoot {
    static defaultStore = 'per-aggregate'; // default: 'global'
}
```

The library selects the Durable Object instance by name:

| `static defaultStore` | Instance name | Instances |
|---|---|---|
| `'global'` (default) | `'global'` | One for all aggregates with `'global'` |
| `'per-aggregate'` | The aggregate ULID | One for each aggregate |

If the value is not `'global'` or `'per-aggregate'`, the library throws an error. Both values use the same Durable Object class, the same binding, and the same table schema (section 8.3). Section 8.2 compares them.

Your code can also name the instance for one call, for example one instance for each tenant:

```js
const order = await OrderAggregateRoot.store(`tenant-${tenantId}`).load(orderUlid);
await order.place(items).save();
```

`store(name)` returns an object with a `load()` method. The aggregate remembers the name, thus `save()` uses the same instance. A name from `store()` replaces `static defaultStore`. Your code must give the same name for an aggregate each time. With a different name, `load()` reads another instance, and the aggregate looks empty.

A class cannot have a static method and a static property with the same name. Thus the class setting has the name `defaultStore`, and the method has the name `store`.

CAUTION: If an aggregate class has stored events, do not change its `static defaultStore`, its `static binding`, or the names that your code gives to `store()`. The library does not move events. After the change, `load()` reads from the other instance, and the aggregates look empty. To move the events, you must copy them with a one-time script. The library does not include this script.

### 8.2 Global or per aggregate: details

Each aggregate class selects its mode. You can use both modes in one application.

`src/aggregates/SettingsAggregateRoot.js`:

```js
// One instance for all settings aggregates, and for all other 'global' classes.
export default class SettingsAggregateRoot extends AggregateRoot {}
```

`src/aggregates/UserAggregateRoot.js`:

```js
// One instance for each user.
export default class UserAggregateRoot extends AggregateRoot {
    static defaultStore = 'per-aggregate';
}
```

Section 3 uses the default, `'global'`, for `UserAggregateRoot`. This example shows the other mode.

#### What happens in a request

With `'global'`:

1. The Worker calls `EVENT_STORE.getByName('global')`. All requests for all `'global'` aggregates go to this one instance.
2. The instance reads or writes the rows of one aggregate in its `events` table. The table has the events of all `'global'` aggregates.

With `'per-aggregate'`:

1. The Worker calls `EVENT_STORE.getByName(userUlid)`. Each aggregate has its own instance.
2. The first `save()` of a ULID makes the table in the instance. The table has the events of this aggregate only. A `load()` of an unknown ULID stores nothing.

#### Comparison

| Topic | `'global'` | `'per-aggregate'` |
|---|---|---|
| Instances | One for all `'global'` aggregates of all classes that use the same binding | One for each aggregate |
| Location | Cloudflare makes an instance near its first request. Currently, Cloudflare does not move an instance after it makes it ([Data location](https://developers.cloudflare.com/durable-objects/reference/data-location/)). Thus requests from all regions go to one location. | Each instance is near the first request for its aggregate. For a user, this is usually the user's region. |
| Throughput | Approximately 100 to 250 commands each second, for all `'global'` aggregates together (a low estimate, see below) | The same limit for each aggregate. The total grows with the number of aggregates. |
| Storage limit | 10 GB for all events together on Workers Paid (1 GB on Workers Free). If the instance is full, writes fail with `SQLITE_FULL`, and reads continue ([Limits](https://developers.cloudflare.com/durable-objects/platform/limits/)). | 10 GB for each aggregate on Workers Paid. |
| Storage cost | One database | More than 12 KB for each aggregate. An empty SQLite database uses approximately 12 KB, and the table and its index use some KB more. One million aggregates use more than 12 GB. At $0.20 for each GB-month, 12 GB costs $2.40 each month. The tests did not measure this number. |
| First request for an aggregate | No extra cost. Only the first request of the `'global'` instance takes more time. | 1 row read and 3 rows written for the `CREATE TABLE` in the first `save()` (measured in local workerd). The first call for a new name also takes up to a few hundred milliseconds more, because Cloudflare makes sure that no other location made the instance ([namespace API](https://developers.cloudflare.com/durable-objects/api/namespace/)). |
| Idle time | With steady traffic, the instance stays in memory. | Most instances are idle. After 10 seconds without a request, an instance hibernates, and the runtime removes it from memory. The next request runs the constructor again. Thus that request takes more time ([Lifecycle](https://developers.cloudflare.com/durable-objects/concepts/durable-object-lifecycle/)). |
| Requests and duration | The number of requests is the same in both modes: two for each command. An idle `EventStore` instance has no duration charges, because it uses no timers, no `waitUntil()`, and no WebSockets ([Pricing](https://developers.cloudflare.com/durable-objects/platform/pricing/)). Requests that run at the same time in one instance share its duration. Thus `'global'` can have a little less duration. | |
| Order of events | One order for all `'global'` aggregates of one binding (`sequence`) | Order in one aggregate only |
| Read all events later, for example for a new consumer or a replay | Easy. A new `EventStore` method reads the table in `sequence` order, in pages of less than 32 MiB (section 8.7). | Harder. A Worker cannot list Durable Object instances through its binding. The Cloudflare REST API lists the object IDs of a namespace, with an API token. A script then calls `EVENT_STORE.get(EVENT_STORE.idFromString(id))` for each ID and reads the events. Each row has its `aggregate_ulid`. |
| A hot aggregate | If one aggregate gets many requests, all `'global'` aggregates become slower. An overloaded instance returns `Durable Object is overloaded`. | Only the hot aggregate becomes slower. |
| Consistency | The same in both modes: one writer for each aggregate, and the version check in `save()` | |
| One transaction for two aggregates | Not possible. Each `save()` stores one aggregate. | Not possible |

The throughput estimate: each command needs two calls to the event store, `load()` and `save()`. One Durable Object can process approximately 200 to 500 requests each second, if the requests write to storage ([Rules of Durable Objects](https://developers.cloudflare.com/durable-objects/best-practices/rules-of-durable-objects/)). `load()` only reads. Thus 100 to 250 commands each second is a low estimate. The tests did not measure this number.

The storage estimate for `'global'`: one event uses approximately 0.5 KB to 1 KB with its index entry, if the payload is small. Thus 10 GB holds approximately 10 to 20 million events. The tests did not measure this number.

The storage cost: SQLite storage costs $0.20 for each GB-month, after the first 5 GB-month of the Workers Paid plan ([Pricing](https://developers.cloudflare.com/durable-objects/platform/pricing/)).

#### When to use each mode

Use `'global'` for:

- A small or medium application, with users in one region.
- Aggregates with few instances or little traffic, for example settings or other administration data.
- The first version of an application, if you want to read all events easily later.

Use `'per-aggregate'` for:

- A class with many independent instances that have their own traffic, for example users, carts, documents, or chats.
- Users in many regions. Each instance is near its user.
- A class with hot spots, where one instance can get many requests.

Cloudflare recommends one Durable Object for each entity, and not one global Durable Object ([Rules of Durable Objects](https://developers.cloudflare.com/durable-objects/best-practices/rules-of-durable-objects/)). The `'global'` default does not follow this rule. It is a trade-off: an easy replay and one order of events, with a limit of approximately 100 to 250 commands each second for all `'global'` aggregates together.

Select the mode of each class before you deploy it to production. A later change needs a copy script (the CAUTION in section 8.1).

For `UserAggregateRoot` in the example, `'per-aggregate'` is a good fit if you expect many users or users in many regions. For a later replay, the `users` read model in D1 is not a complete list of ULIDs. If `UserProjection` failed for a `UserCreated` event, D1 has no row for that user. The REST API list of object IDs is complete.

`store(name)` gives more modes, for example one instance for each tenant, or one instance for each class (`store('orders')`). With known names, a script can find each instance for a later replay.

### 8.3 Schema

Each Durable Object instance has one table. The schema is the same for `'global'` and `'per-aggregate'`.

```sql
CREATE TABLE IF NOT EXISTS events (
    sequence       INTEGER PRIMARY KEY,   -- order of all events in this instance
    event_ulid     TEXT    NOT NULL,      -- ULID of the event
    aggregate_type TEXT    NOT NULL,      -- for example 'UserAggregateRoot'
    aggregate_ulid TEXT    NOT NULL,
    version        INTEGER NOT NULL,      -- 1, 2, 3, and more for each aggregate
    type           TEXT    NOT NULL,      -- for example 'UserCreated'
    schema_version INTEGER NOT NULL DEFAULT 1, -- version of the payload shape (section 4.5)
    payload        TEXT    NOT NULL,      -- JSON
    created_at     TEXT    NOT NULL,      -- ISO 8601, UTC
    metadata       TEXT,                  -- JSON of meta.custom, or NULL (after version 0.3.0)
    UNIQUE (aggregate_ulid, version)
);
```

| Part | Job |
|---|---|
| `sequence` | Gives one order to all events in the instance. It is an alias for the SQLite row ID. Thus it needs no extra index. |
| `UNIQUE (aggregate_ulid, version)` | Makes `load()` fast: SQLite reads only the rows of one aggregate. It also stops two events with the same version. |
| `event_ulid` | Has no index. A ULID is unique, and each index adds one written row for each event. |
| `payload` | JSON text. SQLite JSON functions, for example `json_extract()`, can read it in a manual query. |
| `metadata` | JSON text of `meta.custom`, apart from the payload. NULL for an event without metadata. |

### 8.4 Durable Object class

The library exports this class (`src/event-store.js`). Your Worker entry exports it again (section 3). It has two RPC methods:

- `load(aggregateUlid, afterVersion = 0)` returns `{ rows, complete }`: one page of the rows after `afterVersion`, in version order, of 16 MiB or less. If `complete` is `false`, the caller asks for the next page. If the table does not exist, it returns no rows and stores nothing.
- `append(aggregateType, aggregateUlid, expectedVersion, events)` makes the table on the first call. Then, in one `transactionSync()`, it compares the last stored version with `expectedVersion` and inserts the events. It returns `{ stored, lastVersion }`.

A retry after a lost response is safe. The first part of the batch, or all of it, can be stored already. A batch always starts after the expected version. If the stored event at the end of that part is the same event, `append()` inserts only the rest of the batch and returns `{ stored: true }`. Thus a `save()` that failed after the store call, and a later `save()` with more events, store each event one time. If the stored event is a different event, `append()` returns `{ stored: false }`.

Tested results (wrangler 4.156.1, local workerd, compatibility dates 2026-04-01, 2026-10-01 and 2026-11-01):

- This class, with the full schema, ran in the prototype of section 14 and in the test suite of the library.
- The sync `CREATE TABLE IF NOT EXISTS` works. The rows stay after a restart.
- `load()` returns the rows in version order (in the first version, as one array; now in pages).
- If an `INSERT` fails, `transactionSync()` removes all rows of that call. A failed call does not use a `sequence` value.
- `load()` and `append()` are sync methods. The Worker still gets a value that it can `await`.

### 8.5 Why `append()` returns a result for a conflict

The first tested version of `append()` threw an error for a version conflict. The current version returns `{ stored: false }` instead, for two reasons:

- Workers RPC keeps the `name` of an error only with a compatibility date of 2026-04-21 or later. It never keeps the class. A returned value does not depend on the compatibility date.
- In `wrangler dev`, each error that a Durable Object throws shows as an uncaught error in the log. A version conflict is a normal result.

`save()` reads the result. If `stored` is `false`, it throws the `ConcurrencyError` class of the library. Then your code can use `instanceof` (section 5.3).

The test of the current version confirmed this. With the compatibility dates 2026-04-01 and 2026-11-01, `error instanceof ConcurrencyError` is `true`. The `wrangler dev` log shows no error for the conflict.

### 8.6 Cost

Tested in local workerd, with the billing rules of the [Durable Objects pricing page](https://developers.cloudflare.com/durable-objects/platform/pricing/):

| Operation | Rows read | Rows written |
|---|---|---|
| `load()` of an aggregate with N events | N or N + 1 | 0 |
| `load()` of a new aggregate | 0, and one check for the table until the instance knows that the table exists | 0 |
| The first `append()` to a new instance (the `CREATE TABLE`). With `'per-aggregate'`, this is the first `save()` of each aggregate. | 1 | 3 |
| `append()`, the version check, one time for each call | 1 (0 for a new aggregate) | 0 |
| `append()`, for each event | 0 | 2 (the row and the `UNIQUE` index) |

The Workers Paid plan includes 25 billion rows read and 50 million rows written each month.

### 8.7 Size limits

Two Cloudflare limits apply:

- One row can have a maximum of 2 MB. Thus the JSON payload of one event must be less than approximately 2 MB.
- The arguments and the return value of one RPC call can have a maximum of 32 MiB.

Tested results:

- Local workerd does not apply the 2 MB limit. It stored an event of 2.5 MB, and it failed only at approximately 8 MiB (`SQLITE_TOOBIG`). Thus a local test does not find a payload that is too large for Cloudflare.
- A batch of more than 32 MiB fails in the Worker before the call. Nothing is stored.
- The 32 MiB limit also applies to the result of one `load()` call. The first version of the library failed for an aggregate with more than 32 MiB of events.

Thus:

- `save()` checks each payload before the call: 1,900,000 UTF-8 bytes or less. This leaves room for the other columns. If the check fails, `save()` throws an error and stores nothing. The behavior is then the same in local tests and on Cloudflare.
- The runtime stops a batch of more than 32 MiB before the call, with a clear error. Thus the library does not check the batch.
- `save()` sends all new events in one call, because one call is one transaction with one version check. It does not split a batch.
- `load()` reads the events in pages of 16 MiB or less. The page size counts each character as 2 bytes, because RPC can send a string as UTF-16. A test loads an aggregate with 36 MB of events.
- The total size of one aggregate is a design limit (section 10, item 8).

### 8.8 Schema changes in the future

Durable Object SQLite does not allow `PRAGMA user_version`. The test gave `not authorized: SQLITE_AUTH`.

Versions 0.2 and 0.3 changed the tables of older versions at the first call: they added a missing column or table. The library had no users yet. Thus, after version 0.3.0, the library removed this code. The event store makes its two tables in one transaction at its first write, and it does not change older tables.

If the schema changes after the first users, a small migrations table must keep the schema version. The Cloudflare documentation recommends such a table.

## 9. Library exports

| Export | Kind | Description |
|---|---|---|
| `AggregateRoot` | class | Base class for aggregates |
| `EventConsumer` | class | Base class for consumers |
| `EventStore` | class | The Durable Object. Export it from your Worker entry. |
| `configure(options)` | function | Gives the events and the consumers to the library |
| `ulid()` | function | Makes a new ULID |
| `isUlid(value)` | function | Returns `true` for a valid ULID in the canonical form |
| `ConcurrencyError` | class | Error from `save()`: another request stored events first. Nothing is stored. |
| `ConsumerError` | class | Error from `save()`: a consumer failed. The events are stored. |

`configure()` options:

| Option | Default | Description |
|---|---|---|
| `events` | (required) | A Vite glob object (form 1), or a function that gets an event name and returns `import()` of its file (form 2). The library uses the default export. |
| `consumers` | `[]` | A Vite glob object, or an array of consumer classes |
| `binding` | `'EVENT_STORE'` | Name of the Durable Object binding in the Wrangler configuration |

The library gets the binding through `import { env } from 'cloudflare:workers'`. Thus `load()` has no `env` parameter.

## 10. Things that you can miss

1. **Concurrency.** Two requests can change the same aggregate at the same time. The version check in `save()` stops the second request.
2. **Typos in `case` labels.** Use ESLint with the rule `no-undef`. It finds a typo in a class label (section 6.4). Unit tests for each aggregate and consumer also find these errors.
3. **Payload changes in the future.** Add an upcaster to the event class (section 4.5). An old event does not have a new field, because the library does not run the constructor on load. The upcaster gives it the field.
4. **A consumer error after the events are stored.** There is no queue and no replay. Thus a failed consumer leaves the read model out of date, and there is no automatic repair. The same problem occurs if the Worker stops after the call to the event store and before the consumers finish. To decrease this risk:
   - Make each consumer safe to run again for the same event, for example with `INSERT ... ON CONFLICT DO UPDATE`.
   - Log the event ULID (`meta.eventUlid`) of each failure.
   - If its throughput is sufficient, use the default event store, `'global'`. Then a small replay function is easy to add later. With `'per-aggregate'`, a replay needs the list of object IDs from the Cloudflare REST API (section 8.2).
5. **Personal data.** Events are permanent. You cannot delete an email address from an event. Put as little personal data in events as you can.
6. **Tests.** For a unit test of an aggregate, `fromHistory()` and `unsavedEvents` need no event store (version 0.3.0). For a unit test of a consumer, `testEvent()` makes the events (after version 0.3.0). For integration tests, use the Cloudflare Vitest integration (`@cloudflare/vitest-plugin`).
7. **Custom metadata.** An audit trail often needs the user that started the action, or a request ID. After version 0.3.0, `withMetadata({ actorUlid })` on the aggregate object adds such values to each later event, in `event.meta.custom`. The plan had `recordThat(event, { actorUlid })`. It was not selected: domain data belongs in the payload, and one entry point is sufficient.
8. **Large aggregates.** `load()` reads the events in pages (section 8.7). Thus the limits for one aggregate are 10 GB of storage, and the time and memory of the Worker to apply all events. There are no snapshots. Thus design each aggregate with a limited life, for example one order, not one customer for all time.

## 11. What other libraries do

| Library | Event-to-method map | What this plan copies | Source |
|---|---|---|---|
| Spatie v7 (PHP) | PHP type hints | `recordThat()`. Apply on record. The version check (`CouldNotPersistAggregate`). | [docs](https://spatie.be/docs/laravel-event-sourcing/v7/using-aggregates/writing-your-first-aggregate), [code](https://github.com/spatie/laravel-event-sourcing) |
| NestJS CQRS | `'on' + event.constructor.name` | The class name as the event name | [code](https://github.com/nestjs/cqrs/blob/master/src/mixins/with-aggregate-root.mixin.ts) |
| Emmett | A `switch` on `event.type` in one `evolve()` function | One entry point with a `switch`. Metadata separate from the payload. | [repo](https://github.com/event-driven-io/emmett) |
| Emmett Durable Objects sample | The command logic runs inside the Durable Object. | Not copied. In this model, a command has no `await`, but the read models must also be in the Durable Object. You selected commands that run in the Worker. | [sample](https://github.com/event-driven-io/emmett/blob/main/samples/cloudflare/durable-objects/README.md) |
| Castore | A `switch` on `type` in one reducer | One entry point with a `switch`. The shape of the metadata. | [repo](https://github.com/castore-dev/castore) |
| Event sourcing on Cloudflare (Kieran Gray) | One Durable Object for each aggregate | The warnings about the limits, and the gap between the store call and the side effects | [article](https://kgdev.me/posts/event-sourcing-cloudflare/) |

## 12. Decisions for you

| # | Question | Status | Decision or recommendation |
|---|---|---|---|
| 1 | Event class (section 4.1) | Decided | A plain class, with no base class |
| 2 | Discovery (section 7) | Decided | Vite globs (form 1) |
| 3 | The `load()` chain (section 2) | Decided | Two statements |
| 4 | Access to metadata (section 4.3) | Decided | `event.meta`, with `meta.eventUlid` for the ULID of the event |
| 5 | Labels in a `switch` (section 6.4) | Decided | The class (form B) |
| 6 | Event store mode (section 8.2) | Decided | `'global'` is the default. `'per-aggregate'` is the other value. |

## 13. Implementation status (version 0.3.0)

Implemented in version 0.2.0:

- The library makes ULIDs itself (`src/ulid.js`). Thus it has no runtime dependencies. The only runtime import is `cloudflare:workers`.
- The package format: ES modules only.
- A guard in `load()`: if the stored aggregate type is not the same as the class, `load()` throws an error.
- The size checks in `save()` (section 8.7).
- New instances without stored data: only `append()` makes the table. A `load()` of an unknown ULID stores nothing. A test confirms this.
- Paging in `load()`, for an aggregate with more than 32 MiB of events (section 8.7).
- `store(name)`, for an event store instance with a name from your code (section 8.1).
- Upcasters (`static upcasters`) and former class names (`static formerNames`) (section 4.5 and 4.4). A table from version 0.1 gets the `schema_version` column on its first use.
- `recordThat()` gives the event its own copies of the payload values before it freezes the event. Thus the objects of your code stay unchanged.
- `recordThat()` in `applyEvents()` throws a clear error.
- `save()` registers its work with `waitUntil()`. If the client disconnects, the consumers get up to 30 seconds more.
- `save()` calls `append()` one more time after a Durable Object reset (`error.retryable` or `error.durableObjectReset`, but not `error.overloaded`).
- A failed upcaster gives an error with the class name and the event ULID.

Implemented in version 0.3.0:

- Delivery with a lease. The event store keeps a delivery cursor and a lease for each aggregate (table `deliveries`, `WITHOUT ROWID`). The consumers get the events of each aggregate in version order, at least one time.
- `save()` sends a lease token with `append()` if there are consumers. If `append()` gives the lease, `save()` delivers the events, and it calls `ack()` after each batch. `ack()` returns the events that other calls stored in the meantime. If another call holds the lease, `save()` returns, and that call delivers the events. A lease expires after 60 seconds.
- `redeliver()` for a cron trigger, and `AggregateRoot.redeliver(ulid)` for one aggregate. After a consumer error, the lease is free, and the next `save()` or `redeliver()` delivers the events again.
- Consumer-major order, `static independent`, and `handleAll(events)`.
- `replay()`, with the property `static replay = false` of section 6.3. It reads one instance with the RPC method `readAll()`.
- `forget()`, and the consumer method `forget()`. The table `forgotten` keeps the forgotten ULIDs.
- Apply what you store: `recordThat()` does not change the event object of your code. The aggregate and the consumers get a frozen copy, made from the JSON payload. The size check of the payload runs in `recordThat()`.
- `start()`, `fromHistory()`, and `unsavedEvents`.
- `static storeName`, and the options `locationHint` and `jurisdiction` of `configure()`. `configure()` throws an error for an unknown option.
- `DurableEventsError` with a `code` for all errors of the library. A `ConsumerError` keeps the events in properties that are not enumerable, and it has `toJSON()`.
- Each call to the event store tries 3 times at most, with backoff and a new stub (`src/store.js`).
- The RPC method `stats()`, for monitoring.
- TypeScript declarations.

Version 0.3.0 changed these statements of the plan. The README has the current behavior:

- Section 1: `replay()` and TypeScript declarations are in scope now.
- Section 2 and section 5.3: if another `save()` of the aggregate holds the lease, `save()` returns before its events are delivered.
- Section 3: the `UserCreated` event of the README has no password hash (section 4.2).
- Section 4.2: the names `meta` and `constructor` are reserved. A property with a symbol key, and a property that is not enumerable, cause an error.
- Section 5.1 and section 5.2: the members `start()`, `fromHistory()`, `forget()`, `redeliver()`, `unsavedEvents`, and `storeName` are new. `load()` and `start()` throw an error for a field with the name `ulid`, `version`, `unsavedEvents`, `recordThat`, or `save`.
- Section 6.3: the library has `replay()`.
- Section 8.3 and section 8.4: the event store also has the tables `deliveries` and `forgotten`, and the RPC methods `ack()`, `claim()`, `undelivered()`, `readAll()`, `forget()`, `activeLease()`, and `stats()`. After a retry, `append()` compares each stored event of the batch, not only the last one.
- Section 8.6: with consumers, one `save()` of one event writes 4 rows: 2 for the event, and 2 for the delivery row (measured in local workerd).
- Section 8.7: `recordThat()` checks the size of each payload.
- Section 9: the library also exports `DurableEventsError`, `redeliver()`, and `replay()`. `configure()` also has the options `locationHint` and `jurisdiction`.
- Section 10, item 4: `redeliver()` and `replay()` repair a read model.
- Section 10, item 5: `forget()` erases the payloads of an aggregate.

Implemented in version 0.4.0:

- Custom metadata: `withMetadata()` and `event.meta.custom` (section 10, item 7). The event store keeps it in the column `metadata`. `forget()` erases it with the payload.
- `history(ulid, { after, until })`: the stored events of one aggregate. The RPC method `load()` had the argument `untilVersion` already.
- `event.meta.store`: the name of the event store instance.
- `testEvent()`, and `fromHistory()` with events from the library. With the events of `history()`, `fromHistory()` gives the state at an earlier version.
- The removal of the code for older versions, because the library has no users yet. This code changed older tables. It also delivered without a lease for an event store of version 0.2, and it checked the field `static store` of version 0.1.

Implemented in version 0.5.0:

- A failed consumer stops the delivery of the aggregate for all consumers. The next `save()`, `AggregateRoot.redeliver()`, or the cron `redeliver()` gives the events again to all consumers, from the failed event.
- `listBehind()` lists the stopped deliveries. `skip()` skips the failed event for all consumers.
- The removal of `rebuild()`, the `replay()` filters, and the catch-up for each consumer.
- The removal of the errors for `static independent` and `static defaultStore`.

Implemented after version 0.5.0 (not released):

- The removal of `forget()`, the consumer method `forget()`, and the table `forgotten`. The library must not erase stored events. The project that uses the library decides how it handles personal data. Thus the statement of section 10, item 5, is correct again.

Not implemented:

- An in-memory store for tests (section 8.1, item 3). For a unit test of an aggregate, `fromHistory()` needs no event store. For a consumer, `testEvent()` makes the events.
- Snapshots.

## 14. How this plan was tested

All tests ran locally on 2026-11-02. Nothing was deployed to Cloudflare.

| Tool | Version |
|---|---|
| wrangler | 4.156.1 (esbuild 0.28.2) |
| Vite | 8.3.5 (Rolldown 1.2.16), @cloudflare/vite-plugin 1.67.0 |
| Vitest | 5.0.5, @cloudflare/vitest-plugin 1.4.12 |
| workerd (local) | 1.20261101.1 |

There were two kinds of tests:

- Small experiments for each tool. They tested the Vite glob in `vite dev`, `vite build`, `vite preview`, and Vitest. They also tested the template string import in wrangler, and the SQLite schema.
- A small throwaway prototype of the library. It ran the example of section 3 in `wrangler dev` (form 2) and in `vite dev` (form 1). The prototype is not part of the repository.

These prototype checks passed:

- A new user: HTTP 201. The event store has 2 events, and the D1 row has `active = 1`.
- A second `markActive()` on an active user records no event.
- Two copies of one aggregate: the second `save()` throws, and `error instanceof ConcurrencyError` is `true`. This also works with the compatibility date 2026-04-01. The stored versions do not change.
- `static store = 'per-aggregate'` (now `static defaultStore`) stores the events in a different instance.
- A minified build with the default `keep_names` works.
- With `"keep_names": false`, the Worker does not start. The error comes from the start-up check of section 7.4, before any request. No event is stored.
- A Vite build with `minify: true` and no `keepNames` also stops at start-up. No event is stored.
- A consumer that throws an error: `save()` throws a `ConsumerError` with `cause`, `event`, and `consumer`. Both events stay stored, and the later consumers do not run. A second `save()` on the same object stores nothing.

These points are not tested:

- The size checks in `save()` (section 8.7) on Cloudflare. The test suite of the library tests them in local workerd only.
- Form 2 with Vite.
- A deployment to Cloudflare. All numbers come from local workerd.
