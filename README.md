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

The setup below uses Vite with `@cloudflare/vite-plugin`. Vite finds the event and consumer files, thus you keep no lists.

## Setup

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
        // The class names are the event names in the event store. Keep them.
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

Use only JSON values in a payload. The library adds a read-only `event.meta`: `eventUlid`, `type`, `aggregateType`, `aggregateUlid`, `version`, and `createdAt`.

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

## Event store modes

```js
export default class UserAggregateRoot extends AggregateRoot {
    static store = 'per-aggregate'; // default: 'global'
}
```

- `'global'`: one Durable Object instance keeps the events of all `'global'` aggregates.
- `'per-aggregate'`: each aggregate has its own instance. Use this mode for many aggregates, or for users in many regions.

CAUTION: Select the mode of each class before production. The library does not move stored events to another instance.

## Errors

| Error | Cause | Stored |
|---|---|---|
| `ConcurrencyError` | Another request stored events for the same aggregate first. | Nothing |
| `ConsumerError` | A consumer threw an error. `error.cause` is the original error. | The events |

After a `ConsumerError`, do not run the command again. Log `error.event.meta.eventUlid`.

## Limits

- The payload of one event must be less than 1.9 MB.
- All new events of one `save()` must be less than 30 MiB.
- `load()` reads all events of an aggregate. There are no snapshots. Thus keep each aggregate small.

## Tests

```bash
npm test
```
