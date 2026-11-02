# durable-events

Simple event sourcing for Cloudflare Workers. A SQLite-backed Durable Object is the event store.

- Events are plain classes with a payload.
- Aggregate roots have ULID identifiers.
- Consumers (projectors and reactors) run immediately after the events are stored. There are no queues.
- One event store for all aggregates, or one event store for each aggregate.

The design is in [docs/syntax-plan.md](docs/syntax-plan.md).

## Install

```bash
npm install github:otar/durable-events
```

```bash
npm install -D vite @cloudflare/vite-plugin wrangler
```

Your `package.json` must have `"type": "module"`. Vite finds the event and consumer files, thus you keep no lists. For a project without Vite, see [Without Vite](#without-vite).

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
import { configure } from 'durable-events';

configure({
    events: import.meta.glob('./events/*.js', { eager: true, import: 'default' }),
    consumers: import.meta.glob('./consumers/*.js', { eager: true, import: 'default' }),
});
```

If your Durable Object binding has a different name, add the option `binding: 'MY_BINDING'`.

## Events

Each file in `src/events/` has one class as its default export. The class name must be the same as the file name.

```js
// src/events/UserCreated.js
export default class UserCreated {
    constructor(email, passwordHash) {
        this.email = email;
        this.passwordHash = passwordHash;
    }
}
```

```js
// src/events/UserMarkedActive.js
export default class UserMarkedActive {}
```

Use only JSON values in a payload: strings, finite numbers, booleans, `null`, arrays, and plain objects. `undefined` is not a JSON value. The library adds a read-only `event.meta`: `eventUlid`, `type`, `aggregateType`, `aggregateUlid`, `version`, and `createdAt`.

## Change an event

The stored events never change. If the payload of an event class changes, add an upcaster to the class. `load()` runs the upcasters for the old events. Thus `applyEvents()` always gets the current shape.

```js
// src/events/UserCreated.js
export default class UserCreated {
    // Each function changes a stored payload by one version.
    // Add new functions only at the end. Do not remove or reorder them.
    static upcasters = [
        // Version 1 to 2: a new property, with a value for the old events.
        (payload) => ({ locale: 'en', ...payload }),

        // Version 2 to 3: a renamed property.
        ({ email, ...payload }) => ({ emailAddress: email, ...payload }),
    ];

    constructor(emailAddress, passwordHash, locale) {
        this.emailAddress = emailAddress;
        this.passwordHash = passwordHash;
        this.locale = locale;
    }
}
```

The current version of an event class is the number of its upcasters plus 1. The event store keeps this version with each event, and `load()` runs only the missing steps. An upcaster must be sync, and it must return a plain object.

Put `...payload` last. Then a value that the stored event has already wins. This keeps a step correct also for an event that has the new shape already, for example an event from before you added the upcaster.

`load()` does not run the constructor. Thus a default value in the constructor does not apply to old events. Use an upcaster.

If you rename an event class, add the old name to `formerNames`. The stored events with the old name then load as the renamed class:

```js
// src/events/UserRegistered.js (the old name was UserSignedUp)
export default class UserRegistered {
    static formerNames = ['UserSignedUp'];
}
```

An aggregate class also accepts `static formerNames`. For event classes, `formerNames` needs the Vite globs.

## Aggregates

```js
// src/aggregates/UserAggregateRoot.js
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

## Consumers

Each file in `src/consumers/` has one class that extends `EventConsumer`. Each consumer gets each new event. The consumers run in the order of their file names.

```js
// src/consumers/UserProjection.js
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
                await env.DB.prepare('UPDATE users SET active = 1 WHERE ulid = ?').bind(ulid).run();
                break;
        }
    }
}
```

This consumer needs the `users` table in D1:

```bash
npx wrangler d1 execute DB --local --command "CREATE TABLE users (ulid TEXT PRIMARY KEY, email TEXT NOT NULL, active INTEGER NOT NULL)"
```

## Use

```js
// src/index.js
import './event-sourcing.js';
import { ConcurrencyError, ulid } from 'durable-events';
import UserAggregateRoot from './aggregates/UserAggregateRoot.js';

export { EventStore } from 'durable-events';

export default {
    async fetch(request) {
        const { email, passwordHash } = await request.json();
        const userUlid = ulid();

        try {
            const user = await UserAggregateRoot.load(userUlid);
            await user.create(email, passwordHash).markActive().save();
        } catch (error) {
            if (error instanceof ConcurrencyError) {
                return new Response('Conflict', { status: 409 });
            }

            throw error;
        }

        return Response.json({ ulid: userUlid }, { status: 201 });
    },
};
```

`save()` does these steps:

1. It stores all new events in one transaction, with a version check.
2. It calls `handle()` of each consumer for each new event.
3. It returns the aggregate.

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

## Event store instances

Each aggregate class has a default event store:

```js
export default class UserAggregateRoot extends AggregateRoot {
    static defaultStore = 'per-aggregate'; // default: 'global'
}
```

- `'global'`: one Durable Object instance keeps the events of all `'global'` aggregates.
- `'per-aggregate'`: each aggregate has its own instance. Use this mode for many aggregates, or for users in many regions.

Your code can also name the instance, for example one instance for each tenant:

```js
const order = await OrderAggregateRoot.store(`tenant-${tenantId}`).load(orderUlid);
await order.place(items).save();
```

`save()` uses the same instance as `load()`. Give the same name for an aggregate each time. With a different name, the aggregate looks empty.

CAUTION: Select the instance of each aggregate before production. The library does not move stored events to another instance.

## Errors

| Error | Cause | Stored |
|---|---|---|
| `ConcurrencyError` | Another request stored events for the same aggregate first. | Nothing |
| `ConsumerError` | A consumer threw an error. `error.cause` is the original error. | The events |

After a `ConsumerError`, do not run the command again. Log `error.event.meta.eventUlid`.

If the Worker does not start and the error says that "the build tool changed the class names", set `keepNames` (Vite) or remove `"keep_names": false` (wrangler). A second message about a missing `EventStore` export comes from the same cause.

## Limits

- The payload of one event must be 1,900,000 bytes or less.
- The new events of one `save()` must be less than 32 MiB together. This is a limit of Cloudflare RPC.
- `load()` reads the events in pages. The limits for one aggregate are 10 GB of storage, and the time and memory of the Worker to apply all events. There are no snapshots. Thus keep each aggregate small.

## Without Vite

Wrangler alone cannot find files. Give the events as a function, and the consumers as an array:

```js
import { configure } from 'durable-events';
import UserProjection from './consumers/UserProjection.js';

configure({
    events: (name) => import(`./events/${name}.js`),
    consumers: [UserProjection],
});
```

The consumers run in the order of the array. Do not set `"keep_names": false` in `wrangler.jsonc`.

## Tests

```bash
npm test
```
