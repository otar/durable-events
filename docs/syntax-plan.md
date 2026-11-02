# durable-events: syntax plan

Status: draft 2 for review. This document gives the public syntax and the event store schema. The implementation plan comes after the syntax is approved.

The model is [spatie/laravel-event-sourcing v7](https://spatie.be/docs/laravel-event-sourcing/v7/introduction), with fewer features.

## Changes from draft 1

| Draft 1 | Draft 2 | Reason |
|---|---|---|
| `retrieve()` and `persist()` | `load()` and `save()` | Your request |
| One `apply<EventName>()` method for each event | One `applyEvents(event)` method | Your request: one entry point |
| One `on<EventName>()` method for each event | One `handle(event)` method | Your request: one entry point |
| `Projector` and `Reactor` | One `EventConsumer` class | Your request. Section 6.3 gives the evaluation. |
| `class UserCreated extends DomainEvent` with `super()` | A plain class: `class UserCreated` | Section 4.1 |
| A manual list in `src/events/index.js` | Discovery of the `events` folder | Section 7 |
| `UserAggregate`, `UserProjector` | `UserAggregateRoot`, `UserProjection` | Your names |
| A draft schema | A tested schema and Durable Object class | Section 8 |

## 1. Scope

| In scope | Out of scope |
|---|---|
| A SQLite-backed Durable Object keeps the events (the event store). | Snapshots |
| Event classes with a payload | Replay tools |
| Aggregate roots with ULID identifiers | Queues and background consumers |
| An optional event store for each aggregate, for scale | Aggregate partials |
| Event consumers | TypeScript (for now) |

## 2. What "sync" means

A Worker can call a Durable Object only with an async call. Thus your code has two `await` keywords: one at `load()` and one at `save()`.

All other library code is sync: event constructors, aggregate commands, `recordThat()`, and `applyEvents()`.

There are no queues. `save()` stores the events, runs all consumers, and then returns. A `handle()` method can be sync or async. The library awaits each `handle()` call before it starts the next one.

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
        switch (event.constructor.name) {
            case 'UserCreated':
                this.email = event.email;
                break;

            case 'UserMarkedActive':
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

export default class UserProjection extends EventConsumer {
    async handle(event) {
        const ulid = event.meta.aggregateUlid;

        switch (event.constructor.name) {
            case 'UserCreated':
                await env.DB
                    .prepare('INSERT INTO users (ulid, email, active) VALUES (?, ?, 0)')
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

### `src/event-sourcing.js` (setup file)

Select one of the two forms. Section 7 compares them.

```js
import { configure } from 'durable-events';

// Form 1: Vite with @cloudflare/vite-plugin. No list of files.
configure({
    events: import.meta.glob('./events/*.js', { eager: true, import: 'default' }),
    consumers: import.meta.glob('./consumers/*.js', { eager: true, import: 'default' }),
});
```

```js
import { configure } from 'durable-events';
import UserProjection from './consumers/UserProjection.js';

// Form 2: wrangler only. No list of events. A short list of consumers.
configure({
    events: (name) => import(`./events/${name}.js`),
    consumers: [UserProjection],
});
```

### `src/index.js` (Worker entry)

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

### `vite.config.js` (form 1 only)

```js
import { defineConfig } from 'vite';
import { cloudflare } from '@cloudflare/vite-plugin';

export default defineConfig({
    plugins: [cloudflare()],
});
```

## 4. Events

### 4.1 Why draft 1 had `super()`, and why draft 2 has no base class

`super()` is a JavaScript rule, not a library rule. If a class extends another class and has its own constructor, the constructor must call `super()` before it uses `this`. If it does not, JavaScript throws a `ReferenceError`. PHP has no such rule, thus Spatie events do not need it.

There are two correct forms:

| Form | Syntax | Result |
|---|---|---|
| A. Base class | `class UserCreated extends Event { constructor(email) { super(); this.email = email; } }` | One more line in each event with a payload. In Workers, `Event` is also a global class. If the import is missing, the class extends the runtime `Event`. |
| B. Plain class (recommended) | `class UserCreated { constructor(email) { this.email = email; } }` | No `super()`, no import, no name conflict. |

Form B works because the library does not need a base class to identify an event. Each class in the `events` folder is an event (section 7). The library adds the metadata to the object itself (section 4.3).

### 4.2 Rules for the payload

- The payload is the set of own properties that the constructor sets.
- Use only JSON values: string, number, boolean, `null`, arrays, and plain objects. The library throws an error for other values, for example `Date`, `Map`, `undefined`, or class instances. Keep a date as an ISO 8601 string.
- The constructor runs only when you record the event. On load, the library makes the object without the constructor (`Object.create()`). Thus, do not put code in the constructor that must also run on load.
- Do not use private fields (`#name`) in an event. An object from `Object.create()` does not have them.
- The library freezes each event. A consumer cannot change an event.
- The property name `meta` is reserved.
- Do not put secrets in an event, for example a plain password. The store keeps each event for all time. Keep a hash.

### 4.3 Metadata

The library adds a read-only `meta` property to each event in `recordThat()` and in `load()`. The property is not enumerable. Thus it is not part of the payload.

| Property | Example | Description |
|---|---|---|
| `meta.id` | `'01JBX…'` | ULID of the event |
| `meta.type` | `'UserCreated'` | Stored event name |
| `meta.aggregateType` | `'UserAggregateRoot'` | Class name of the aggregate |
| `meta.aggregateUlid` | `'01JBW…'` | ULID of the aggregate |
| `meta.version` | `2` | Position of the event in the stream of its aggregate: 1, 2, 3, and more |
| `meta.createdAt` | `'2026-11-02T10:24:28.054Z'` | Time when `recordThat()` recorded the event (ISO 8601, UTC) |

### 4.4 Event names

One name identifies an event in four places:

- The class name: `UserCreated`.
- The file name: `src/events/UserCreated.js`.
- The `type` column in the event store.
- The `case` labels in `applyEvents()` and `handle()`.

The class name must be equal to the file name. The library makes sure of this and throws an error if they are different. This check also finds minified class names (section 7.4).

CAUTION: Do not rename an event class after the store has events of that class. The stored events keep the old name. `load()` then cannot find the class and throws an error.

## 5. Aggregates

### 5.1 Members

| Member | Sync or async | Description |
|---|---|---|
| `static load(ulid)` | async | Loads all events of the aggregate and calls `applyEvents()` for each event. For a new ULID, it gives an empty aggregate with version 0. It throws an error if the value is not a valid ULID. |
| `recordThat(event)` | sync | Adds the metadata, calls `applyEvents()`, and adds the event to the list of new events. Returns `this`. |
| `save()` | async | Stores the new events, then runs the consumers. Returns `this`. |
| `applyEvents(event)` | sync | You write this method. It changes the state for one event. |
| `ulid` | getter | ULID of the aggregate |
| `version` | getter | Version of the last applied event |
| `static store` | property | `'shared'` (default) or `'per-aggregate'`. Refer to section 8.1. |

These names are reserved in an aggregate: `load`, `recordThat`, `save`, `applyEvents`, `ulid`, `version`, and `store`.

The method gets one event. Thus `applyEvent` (singular) is a more exact name. This draft keeps your name, `applyEvents`.

### 5.2 Rules for `applyEvents()`

- Only `applyEvents()` changes the state. A command must not change the state directly. Thus `load()` builds the same state again from the events.
- `recordThat()` calls `applyEvents()` immediately. Thus the next command in a chain sees the new state. In `create(...).markActive()`, the `markActive()` command sees the `email` that `create()` set.
- An event that has no `case` changes nothing. This is correct for events that do not change the state.
- A `case` label with a typo never matches, and no error occurs. Keep the labels equal to the file names.

### 5.3 What `save()` does

1. If there are no new events, `save()` returns immediately.
2. It sends the new events and the expected version to the event store, in one call.
3. The event store starts one SQLite transaction. It makes sure that the last stored version is equal to the expected version. Then it inserts the events.
4. If the versions are not equal, the event store inserts nothing, and `save()` throws a `ConcurrencyError`.
5. `save()` calls `handle()` of each consumer, for each new event, in the run order (section 6.2).
6. `save()` returns the aggregate.

## 6. Event consumers

### 6.1 `handle(event)`

- Each consumer extends `EventConsumer` and has one method: `handle(event)`.
- Each consumer gets all events. It ignores an event that has no `case`.
- `handle()` gets only events that the library recorded or loaded. Thus the check "is this an event?" from your first draft is not necessary.
- At setup, the library makes sure that each consumer extends `EventConsumer`. Thus a wrong file in the `consumers` folder gives a clear error at start-up.
- The library makes one instance of each consumer. Thus a consumer must not keep state between requests. To get bindings, import `env` from `cloudflare:workers`.

### 6.2 Run order

- Form 1 (Vite): the order of the file paths. Vite sorts them by character code: digits, then capital letters, then small letters.
- Form 2 (wrangler): the order of the `consumers` array.

A consumer must not depend on the result of another consumer. If a consumer needs more data, it reads the event, or it loads the aggregate.

### 6.3 Projectors and reactors: the evaluation

In Spatie, the two types have three differences:

| | Projector | Reactor |
|---|---|---|
| Job | Writes a read model | Does a side effect, for example an email |
| On replay | Runs again | Does not run |
| Run order | First | After all projectors |

This library has no replay. Thus only the run order is different. One `EventConsumer` type is simpler, and the rule in section 6.2 removes the need for a fixed order.

If you add replay later, the library must know which consumers it can run again. A static property is sufficient then, for example `static replay = false`.

## 7. Discovery of event classes

### 7.1 Why the library needs the event classes

The `src/events/index.js` file of draft 1 was not a map from events to consumers. It had a different job.

The event store keeps an event as text: a name (`'UserCreated'`) and a JSON payload. On `load()`, the library must make a `UserCreated` object again. Only then does `event.constructor.name` work in `applyEvents()`. Thus the library needs a map from each name to its class.

A Worker has no file system at run time. The bundler adds only the files that the code imports. Thus some code must import each event class. There are three ways to do this:

| Way | Build tool | Event list | Consumer list |
|---|---|---|---|
| Manual imports (draft 1) | Any | Yes, one line for each event | Yes |
| Form 1: `import.meta.glob()` | Vite only | No | No |
| Form 2: `import()` with a template string | wrangler (esbuild) | No | Yes, one line for each consumer |

### 7.2 Form 1: Vite globs

```js
events: import.meta.glob('./events/*.js', { eager: true, import: 'default' }),
```

Vite replaces this call at build time with imports of all matching files. The result is an object: file path → default export.

Tested results (Vite 8.3.5, @cloudflare/vite-plugin 1.67.0):

- It works in `vite dev`, in `vite build`, in `vite preview`, and in Vitest with `@cloudflare/vitest-plugin`.
- The SQLite Durable Object works with the plugin.
- In `vite dev`, a new file in the folder is available on the next request, without a restart.
- The keys are sorted by file path.
- To deploy, run `vite build`, then `wrangler deploy`. Wrangler reads the configuration that Vite writes to `dist/`.

Limits:

- `import.meta.glob()` is a Vite function. Wrangler does not change it and does not show an error at build time. At run time, the call throws a `TypeError`. Thus form 1 needs Vite for each build, also in CI.
- Vite is a second build tool. Your project gets one more configuration file and one more dependency.

### 7.3 Form 2: wrangler and a template string

```js
events: (name) => import(`./events/${name}.js`),
```

The esbuild bundler of wrangler finds all files that match `./events/*.js` at build time and adds them to the bundle. At run time, the library loads a class by its stored name.

Tested results (wrangler 4.156.1, esbuild 0.28.2):

- The bundle has all files from the `events` folder.
- It works in `wrangler dev` with the default configuration.
- For a missing file, the error is `Module not found in bundle: ./events/Nope.js`.

Limits:

- This form loads one file for each known name. It cannot list all files. Thus it does not work for consumers, and form 2 has a short list of consumers.
- `save()` loads the class of each new event through the same function before it stores the event. Thus the library cannot store an event that `load()` cannot find later.

### 7.4 Minification and class names

`event.constructor.name` must give the real class name. A minifier can change class names. Tested results:

| Build | Class names |
|---|---|
| wrangler, default | Kept |
| wrangler, `"minify": true` | Kept, because `keep_names` is `true` by default |
| wrangler, `"minify": true` and `"keep_names": false` | Changed, for example to `f`. The new names are different in each build. |
| Vite, default | Kept. The Worker build is not minified. |
| Vite, `build.minify: true` | Changed, for example to `t` |
| Vite, `build.minify: true` and `build.rolldownOptions.output.keepNames: true` | Kept |

CAUTION: Do not set `"keep_names": false` in wrangler. If you minify with Vite, also set `keepNames: true`. If not, the library stores events under random names, and `load()` cannot find them later.

The check in section 4.4 (class name equal to file name) finds this error at start-up (form 1) or in `save()` (form 2), before the store gets an event.

### 7.5 Recommendation

- The library itself does not depend on Vite. The `events` option accepts a function or an object. The `consumers` option accepts an array or an object.
- If your project uses Vite already, or you want no lists at all, use form 1.
- If you want only wrangler, use form 2. You then keep one short list: the consumers.

## 8. Event store

### 8.1 Switch the event store of an aggregate

Each aggregate class selects its event store with a static property:

```js
export default class OrderAggregateRoot extends AggregateRoot {
    static store = 'per-aggregate'; // default: 'shared'
}
```

The library selects the Durable Object instance by name:

| `static store` | Instance name | Instances |
|---|---|---|
| `'shared'` (default) | `'shared'` | One for all aggregates with `'shared'` |
| `'per-aggregate'` | The aggregate ULID | One for each aggregate |

Both values use the same Durable Object class, the same binding, and the same table.

| | `'shared'` | `'per-aggregate'` |
|---|---|---|
| Cloudflare limits | About 1,000 requests each second and 10 GB, for all these aggregates together | About 1,000 requests each second and 10 GB, for each aggregate |
| Order of events | One global order (`sequence`) | Order in one aggregate only |
| Read all events later, for example for a new consumer | Possible. All events are in one table. | Not possible from the store alone. Cloudflare cannot list Durable Object instances. You need the ULIDs from another source, for example a D1 read model. |

Each command needs two calls to the event store: `load()` and `save()`. Thus one shared store gives about 500 commands each second.

Start with `'shared'`. Use `'per-aggregate'` for an aggregate class with many requests or many events. Cloudflare recommends one Durable Object for each entity, not one global object ([Rules of Durable Objects](https://developers.cloudflare.com/durable-objects/best-practices/rules-of-durable-objects/)).

CAUTION: Do not change `static store` for an aggregate class that has stored events. The library does not move events. After the change, `load()` reads from the other instance, and the aggregates look empty. To move the events, you must copy them with a one-time script. The library does not include this script.

### 8.2 Schema

Each Durable Object instance has one table. The schema is the same for `'shared'` and `'per-aggregate'`.

```sql
CREATE TABLE IF NOT EXISTS events (
    sequence       INTEGER PRIMARY KEY,   -- order of all events in this instance
    id             TEXT    NOT NULL,      -- ULID of the event
    aggregate_type TEXT    NOT NULL,      -- for example 'UserAggregateRoot'
    aggregate_ulid TEXT    NOT NULL,
    version        INTEGER NOT NULL,      -- 1, 2, 3, and more for each aggregate
    type           TEXT    NOT NULL,      -- for example 'UserCreated'
    payload        TEXT    NOT NULL,      -- JSON
    created_at     TEXT    NOT NULL,      -- ISO 8601, UTC
    UNIQUE (aggregate_ulid, version)
);
```

| Part | Job |
|---|---|
| `sequence` | Gives one order to all events in the instance. It is an alias for the SQLite row ID, thus it needs no extra index. |
| `UNIQUE (aggregate_ulid, version)` | Makes `load()` fast: SQLite reads only the rows of one aggregate. It also stops two events with the same version. |
| `id` | Has no index. A ULID is unique, and each index adds one written row for each event. |
| `payload` | JSON text. SQLite JSON functions, for example `json_extract()`, can read it in an ad hoc query. |

### 8.3 Durable Object class

The library exports this class. Your Worker entry exports it again (section 3).

```js
import { DurableObject } from 'cloudflare:workers';

class ConcurrencyError extends Error {
    constructor(message) {
        super(message);
        this.name = 'ConcurrencyError';
    }
}

export class EventStore extends DurableObject {
    constructor(ctx, env) {
        super(ctx, env);
        ctx.storage.sql.exec(`CREATE TABLE IF NOT EXISTS events (...)`); // schema of section 8.2
    }

    load(aggregateUlid) {
        return this.ctx.storage.sql
            .exec(
                'SELECT id, aggregate_type, version, type, payload, created_at FROM events WHERE aggregate_ulid = ? ORDER BY version',
                aggregateUlid,
            )
            .toArray();
    }

    append(aggregateType, aggregateUlid, expectedVersion, events) {
        const sql = this.ctx.storage.sql;

        return this.ctx.storage.transactionSync(() => {
            const { last } = sql
                .exec('SELECT COALESCE(MAX(version), 0) AS last FROM events WHERE aggregate_ulid = ?', aggregateUlid)
                .one();

            if (last !== expectedVersion) {
                throw new ConcurrencyError(`Expected version ${expectedVersion}, found ${last}.`);
            }

            for (const event of events) {
                sql.exec(
                    'INSERT INTO events (id, aggregate_type, aggregate_ulid, version, type, payload, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)',
                    event.id, aggregateType, aggregateUlid, event.version, event.type, event.payload, event.createdAt,
                );
            }

            return sql.exec('SELECT MAX(sequence) AS sequence FROM events').one().sequence;
        });
    }
}
```

Tested results (wrangler 4.156.1, local workerd, compatibility date 2026-10-01):

- The sync `CREATE TABLE IF NOT EXISTS` in the constructor works. The rows stay after a restart.
- `load()` gives a plain array of rows in version order.
- If `append()` throws, `transactionSync()` removes all rows of that call. The `sequence` values are not used up.
- `load()` and `append()` are sync methods. The Worker still gets a value that it can `await`.

### 8.4 Errors over RPC

With a compatibility date of 2026-04-21 or later, Workers RPC keeps the `name` and the `message` of an error. It does not keep the class. In the Worker, `error.name` is `'ConcurrencyError'`, but `error instanceof ConcurrencyError` is `false`.

Thus `save()` examines `error.name` and throws the `ConcurrencyError` class of the library again. Then your code can use `instanceof`:

```js
import { ConcurrencyError } from 'durable-events';

try {
    const user = await UserAggregateRoot.load(userUlid);
    await user.markActive().save();
} catch (error) {
    if (error instanceof ConcurrencyError) {
        return new Response('Conflict', { status: 409 });
    }

    throw error;
}
```

### 8.5 Cost

Tested in local workerd, with the billing rules of the [Durable Objects pricing page](https://developers.cloudflare.com/durable-objects/platform/pricing/):

| Operation | Rows read | Rows written |
|---|---|---|
| `load()` of an aggregate with N events | N + 1 | 0 |
| `load()` of a new aggregate | 0 | 0 |
| `append()`, for each event | 0 | 2 (the row and the `UNIQUE` index) |

The Workers Paid plan includes 25 billion rows read and 50 million rows written each month.

### 8.6 Schema changes in the future

Durable Object SQLite does not allow `PRAGMA user_version`. The test gave `not authorized: SQLITE_AUTH`. If the schema changes in a later version of the library, a small migrations table must keep the schema version. The Cloudflare documentation recommends this.

## 9. Library exports

| Export | Kind | Description |
|---|---|---|
| `AggregateRoot` | class | Base class for aggregates |
| `EventConsumer` | class | Base class for consumers |
| `EventStore` | class | The Durable Object. Export it from your Worker entry. |
| `configure(options)` | function | Gives the events and the consumers to the library |
| `ulid()` | function | Makes a new ULID |
| `ConcurrencyError` | class | Error from `save()` |

`configure()` options:

| Option | Default | Description |
|---|---|---|
| `events` | (required) | A glob object (form 1), or a function that loads a class by name (form 2) |
| `consumers` | `[]` | A glob object (form 1), or an array of classes (form 2) |
| `binding` | `'EVENT_STORE'` | Name of the Durable Object binding in the Wrangler configuration |

The library gets the binding through `import { env } from 'cloudflare:workers'`. Thus `load()` has no `env` parameter.

## 10. Things that you can miss

1. **Concurrency.** Two requests can change the same aggregate at the same time. The version check in `save()` stops the second request.
2. **Typos in `case` labels.** A `case` label with a typo never matches, and no error occurs. Unit tests for each aggregate and consumer find these errors.
3. **Payload changes in the future.** There is no upcaster. Add new fields only, and give each new field a default value in `applyEvents()` and `handle()`. Do not rename or remove a field. For a large change, make a new event class.
4. **A consumer error after the events are stored.** There is no queue and no replay. Thus a failed consumer leaves the read model out of date, and there is no automatic repair. The same occurs if the Worker stops after the store call and before the consumers finish. To decrease this risk:
   - Make consumers idempotent, for example with `INSERT ... ON CONFLICT DO UPDATE`.
   - Log the event ID (`meta.id`) of each failure.
   - Keep `'shared'` as the default store. Then a small replay function is easy to add later.
5. **Personal data.** Events are permanent. You cannot delete an email address from an event. Keep personal data in events to a minimum.
6. **Tests.** A small in-memory event store lets you test aggregates without a Durable Object. For integration tests, use the Cloudflare Vitest integration (`@cloudflare/vitest-plugin`).
7. **Custom metadata.** An audit trail often needs the user that started the action, or a request ID. A possible later addition: `recordThat(event, { actorUlid })`, kept in `event.meta.custom`.

## 11. What other libraries do

| Library | Event-to-handler map | What this plan copies | Source |
|---|---|---|---|
| Spatie v7 (PHP) | PHP type hints | `recordThat()`. Apply on record. The version check (`CouldNotPersistAggregate`). | [docs](https://spatie.be/docs/laravel-event-sourcing/v7/using-aggregates/writing-your-first-aggregate), [code](https://github.com/spatie/laravel-event-sourcing) |
| NestJS CQRS | `'on' + event.constructor.name` | The class name as the event name | [code](https://github.com/nestjs/cqrs/blob/master/src/mixins/with-aggregate-root.mixin.ts) |
| Emmett | A `switch` on `event.type` in one `evolve()` function | One entry point with a `switch`. Metadata apart from the payload. | [repo](https://github.com/event-driven-io/emmett) |
| Emmett Durable Objects sample | The command logic runs inside the Durable Object. | Not copied. This is the "no await inside" model, which you did not select. | [sample](https://github.com/event-driven-io/emmett/blob/main/samples/cloudflare/durable-objects/README.md) |
| Castore | A `switch` on `type` in one reducer | One entry point with a `switch`. The shape of the metadata. | [repo](https://github.com/castore-dev/castore) |
| Event sourcing on Cloudflare (Kieran Gray) | One Durable Object for each aggregate | The warnings about the limits, and the gap between the store call and the side effects | [article](https://kgdev.me/posts/event-sourcing-cloudflare/) |

## 12. Decisions for you

| # | Question | Recommendation | Alternative |
|---|---|---|---|
| 1 | Event class | Plain class, no base class (form B in section 4.1) | `extends Event` with `super()` |
| 2 | Discovery | Form 1 (Vite globs) if you use Vite. If not, form 2. | Manual imports |
| 3 | Name of the aggregate method | `applyEvent` (singular) | `applyEvents` (your name, used in this draft) |
| 4 | Access to metadata | `event.meta.aggregateUlid` | Methods, for example `event.ulid()`. They need a base class (form A). |
| 5 | Default event store | `'shared'` | `'per-aggregate'` |

## 13. Points for the implementation plan

- The behavior when a consumer throws an error: stop at the first error (recommended), or run all consumers and then throw one `AggregateError`.
- The ULID library: `ulid` 3.x with `monotonicFactory()`. It uses `crypto.getRandomValues()`, which Workers supports.
- The limits of Durable Object SQLite: 2 MB for each row and 100 KB for each SQL statement. `save()` must split a large batch of events.
- A guard in `load()`: throw an error if the stored aggregate type is not equal to the class.
- The package format: ES modules only, with `cloudflare:workers` as the only runtime import.
