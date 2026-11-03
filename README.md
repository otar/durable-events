# durable-events

**Event sourcing for Cloudflare Workers, with nothing else to run.**

Your events live in a SQLite-backed Durable Object. Your aggregates enforce the rules. Your read models and side effects get every event, in order, right after the commit. No database server, no message queue, no broker: just plain JavaScript classes and `save()`.

```js
const account = await AccountAggregateRoot.load(accountUlid);

// Checked against the rules, stored with a version check, delivered in order.
await account.withdraw(80).save();
```

## Features

- **Plain classes, no ceremony.** An event is a class with a constructor. An aggregate has commands and one `applyEvents()` method. No decorators, no code generation, no runtime dependencies.
- **Safe under concurrency.** Each `save()` checks the version in one SQLite transaction. Two requests cannot both spend the same money: the second one gets a `ConcurrencyError`, and your code runs the command again on fresh state.
- **Ordered, at-least-once delivery, without a queue.** Each consumer gets the events of an aggregate in version order. The event store remembers how far each delivery got. If a Worker stops halfway, its claim on the delivery expires after a minute, and a later `save()` or a cron `redeliver()` picks up from there.
- **Read models that you can rebuild.** `replay()` gives the stored history to a new or a repaired consumer, page by page.
- **Events that can change.** Upcasters update old payloads when the library reads them, and `formerNames` keeps renamed classes loading. Neither one rewrites the stored events.
- **Your choice of scale and location.** One event store for all aggregates, one for each aggregate, or one for each tenant. Keep the data in the EU with a jurisdiction.
- **Privacy built in.** `forget()` erases the payloads of an aggregate and tells each consumer to erase its copy.
- **Tests without infrastructure.** `fromHistory()` makes an aggregate from events in memory, thus a test of a rule needs no event store.
- **TypeScript ready.** The package has declarations, and `load()` returns the type of your aggregate.

## Example

A bank account must not go below zero. The example has two events, one aggregate, one read model in D1, and a Worker. The amounts are in cents.

Each event is a class in `src/events/`. The file name is the class name, and the class name is the event name in the event store:

```js
// src/events/MoneyDeposited.js
export default class MoneyDeposited {
    constructor(amount) {
        this.amount = amount;
    }
}
```

```js
// src/events/MoneyWithdrawn.js
export default class MoneyWithdrawn {
    constructor(amount) {
        this.amount = amount;
    }
}
```

Each property of an event must be a JSON value: a string, a finite number, a boolean, `null`, an array, or a plain object. For a date, use an ISO 8601 string. When the library loads a stored event, it does not run the constructor.

The aggregate applies the rules. A command records an event, and `applyEvents()` changes the state:

```js
// src/aggregates/AccountAggregateRoot.js
import { AggregateRoot } from 'durable-events';
import MoneyDeposited from '../events/MoneyDeposited.js';
import MoneyWithdrawn from '../events/MoneyWithdrawn.js';

export default class AccountAggregateRoot extends AggregateRoot {
    balance = 0;

    deposit(amount) {
        checkAmount(amount);

        return this.recordThat(new MoneyDeposited(amount));
    }

    withdraw(amount) {
        checkAmount(amount);

        if (amount > this.balance) {
            throw new RangeError('The balance is too low.');
        }

        return this.recordThat(new MoneyWithdrawn(amount));
    }

    // The only place that changes the state. It runs for each recorded event, and for each stored event at load().
    applyEvents(event) {
        switch (event.constructor) {
            case MoneyDeposited:
                this.balance += event.amount;
                break;

            case MoneyWithdrawn:
                this.balance -= event.amount;
                break;
        }
    }
}

// A negative amount, or a string from the JSON of a request, must not change the balance.
function checkAmount(amount) {
    if (!Number.isSafeInteger(amount) || amount <= 0) {
        throw new RangeError('The amount must be an integer of 1 or more.');
    }
}
```

A consumer keeps a read model. This one writes the balance of each account to D1. The number at the start of the file name sets the order of the consumers:

```js
// src/consumers/10-BalanceProjection.js
import { env } from 'cloudflare:workers';
import { EventConsumer } from 'durable-events';
import MoneyDeposited from '../events/MoneyDeposited.js';
import MoneyWithdrawn from '../events/MoneyWithdrawn.js';

export default class BalanceProjection extends EventConsumer {
    async handle(event) {
        // Each consumer gets the events of all aggregates.
        if (event.meta.aggregateType !== 'AccountAggregateRoot') {
            return;
        }

        const { aggregateUlid, version } = event.meta;
        // An event without an amount also changes the version. Else the version check rejects all later events of the account.
        const change = event instanceof MoneyDeposited ? event.amount : event instanceof MoneyWithdrawn ? -event.amount : 0;

        // The version check: each event changes the row one time, also if the library gives the event again.
        await env.DB.batch([
            env.DB.prepare('INSERT INTO balances (ulid, balance, version) VALUES (?, 0, 0) ON CONFLICT (ulid) DO NOTHING').bind(aggregateUlid),
            env.DB.prepare('UPDATE balances SET balance = balance + ?, version = ? WHERE ulid = ? AND version = ?').bind(change, version, aggregateUlid, version - 1),
        ]);
    }
}
```

The Worker runs the commands:

```js
// src/index.js
// Gives the events and the consumers to the library. See step 4 of "Get started".
import './event-sourcing.js';
import { ConcurrencyError, ConsumerError, isUlid } from 'durable-events';
import AccountAggregateRoot from './aggregates/AccountAggregateRoot.js';

// The event store is a Durable Object class. Export it from the Worker entry.
export { EventStore } from 'durable-events';

export default {
    async fetch(request) {
        const { pathname } = new URL(request.url);

        if (pathname !== '/deposit' && pathname !== '/withdraw') {
            return new Response('Not found.', { status: 404 });
        }

        const { accountUlid, amount } = await request.json();

        if (!isUlid(accountUlid)) {
            return new Response('Unknown account.', { status: 404 });
        }

        const account = await AccountAggregateRoot.load(accountUlid);

        try {
            if (pathname === '/deposit') {
                account.deposit(amount);
            } else {
                account.withdraw(amount);
            }

            await account.save();
        } catch (error) {
            if (error instanceof RangeError) {
                return new Response(error.message, { status: 422 });
            }

            if (error instanceof ConcurrencyError) {
                return new Response('The account changed. Try again.', { status: 409 });
            }

            if (error instanceof ConsumerError) {
                // The event is stored, and the next delivery gives it again. Thus the client must not send the request again.
                console.error(error.toJSON());
                return Response.json({ balance: account.balance }, { status: 202 });
            }

            throw error;
        }

        return Response.json({ balance: account.balance });
    },
};
```

`save()` does these steps:

1. The event store compares the version of the account with the version that `load()` gave.
2. If another request changed the account after `load()`, the versions are different. Then the event store stores nothing, and `save()` throws a `ConcurrencyError`.
3. If the versions are equal, the event store stores the new event. The comparison and the write are in one transaction.
4. `BalanceProjection` gets the event and updates the `balances` table.

If `BalanceProjection` fails, the event stays stored, and `save()` throws a `ConsumerError`. The next delivery gives the event to the consumers again (see [Continue after a failure](#continue-after-a-failure)).

## Get started

1. Install the library and the build tools:

   ```bash
   npm install github:otar/durable-events#v0.3.0
   npm install -D vite @cloudflare/vite-plugin wrangler
   ```

   The repository is private. Thus git needs your GitHub credentials, for example an SSH key. Your `package.json` must have `"type": "module"`.

2. Add the event store and the D1 database to `wrangler.jsonc`:

   ```jsonc
   {
       "name": "bank",
       "main": "src/index.js",
       "compatibility_date": "2026-11-01",
       "durable_objects": {
           "bindings": [{ "name": "EVENT_STORE", "class_name": "EventStore" }]
       },
       "migrations": [{ "tag": "v1", "new_sqlite_classes": ["EventStore"] }],
       "d1_databases": [{ "binding": "DB", "database_name": "bank", "database_id": "<id>" }]
   }
   ```

3. Keep the class names in the build, because the class names are the event names in the event store:

   ```js
   // vite.config.js
   import { cloudflare } from '@cloudflare/vite-plugin';
   import { defineConfig } from 'vite';

   export default defineConfig({
       plugins: [cloudflare()],
       build: { rolldownOptions: { output: { keepNames: true } } },
   });
   ```

4. Give the event classes and the consumers to the library. Vite finds the files, thus you keep no lists:

   ```js
   // src/event-sourcing.js
   import { configure } from 'durable-events';

   configure({
       events: import.meta.glob('./events/*.js', { eager: true, import: 'default' }),
       consumers: import.meta.glob('./consumers/*.js', { eager: true, import: 'default' }),
   });
   ```

5. Make the table of the read model, and start the Worker:

   ```bash
   npx wrangler d1 execute DB --local --command "CREATE TABLE balances (ulid TEXT PRIMARY KEY, balance INTEGER NOT NULL, version INTEGER NOT NULL)"
   npx vite dev
   ```

6. In a second terminal, send a deposit and a withdrawal. Then show the `balances` table:

   ```bash
   curl http://localhost:5173/deposit -d '{"accountUlid":"01ARZ3NDEKTSV4RRFFQ69G5FAV","amount":10000}'
   curl http://localhost:5173/withdraw -d '{"accountUlid":"01ARZ3NDEKTSV4RRFFQ69G5FAV","amount":2500}'
   npx wrangler d1 execute DB --local --command "SELECT * FROM balances"
   ```

   The Worker returns `{"balance":10000}`, then `{"balance":7500}`. For a ULID without events, `load()` returns an empty account with version 0. Thus the first deposit opens the account. In your code, `AccountAggregateRoot.start()` makes a new account with a new ULID, without a call to the event store.

Before the first deploy, create the D1 database with `npx wrangler d1 create bank`, and put its ID in place of `<id>`. Then make the `balances` table again, with `--remote` in place of `--local`. For the deploy, read [Run and deploy](docs/reference.md#run-and-deploy). For the requirements, a setup without Vite, and all options, read the [reference](docs/reference.md#install).

## Use cases

### Stop a double withdrawal

Two requests withdraw 80 from an account with a balance of 100. Both requests load the account, and both see 100. The first `save()` stores its event. The second `save()` finds a newer version in the event store. It stores nothing, and it throws a `ConcurrencyError`.

Run the command again on fresh state:

```js
import { ConcurrencyError } from 'durable-events';

// Runs a command, and runs it again after a conflict. Each try loads the aggregate again.
async function retry(command, tries = 3) {
    for (let attempt = 1; ; attempt++) {
        try {
            return await command();
        } catch (error) {
            if (!(error instanceof ConcurrencyError) || attempt === tries) {
                throw error;
            }
        }
    }
}

await retry(async () => {
    const account = await AccountAggregateRoot.load(accountUlid);
    await account.withdraw(80).save();
});
```

The second try loads the balance of 20. Thus `withdraw(80)` throws 'The balance is too low.'.

Why it works: the rule runs on the newest state, and the event store accepts a change only for the version that the rule saw. There are no locks.

### Show a list of transactions

A second read model keeps one row for each transaction. One `save()` can store more than one event. `handleAll()` gets all events of a batch in one call: the new events of one `save()`, or one page of stored events. Thus one D1 call writes all rows:

```js
// src/consumers/20-TransactionList.js
import { env } from 'cloudflare:workers';
import { EventConsumer } from 'durable-events';
import MoneyDeposited from '../events/MoneyDeposited.js';
import MoneyWithdrawn from '../events/MoneyWithdrawn.js';

export default class TransactionList extends EventConsumer {
    async handleAll(events) {
        const transactions = events.filter((event) => event instanceof MoneyDeposited || event instanceof MoneyWithdrawn);

        if (transactions.length === 0) {
            return;
        }

        // The event ULID is the key. Thus an event that the library gives again adds no second row.
        await env.DB.batch(transactions.map((event) => env.DB
            .prepare('INSERT INTO transactions (event_ulid, account_ulid, amount, created_at) VALUES (?, ?, ?, ?) ON CONFLICT (event_ulid) DO NOTHING')
            .bind(event.meta.eventUlid, event.meta.aggregateUlid, event instanceof MoneyDeposited ? event.amount : -event.amount, event.meta.createdAt)));
    }
}
```

Make the table with the event ULID as the primary key, because `ON CONFLICT (event_ulid)` needs this key:

```bash
npx wrangler d1 execute DB --local --command "CREATE TABLE transactions (event_ulid TEXT PRIMARY KEY, account_ulid TEXT NOT NULL, amount INTEGER NOT NULL, created_at TEXT NOT NULL)"
```

Why it works: the library gives each event at least one time, in version order for each aggregate. A consumer must be safe to run again for the same event. There are two ways:

- A row that changes, for example a balance: keep the version of the last event in the row. Change the row only for the next version. This needs the version order of the normal delivery.
- A row for each event, for example a transaction: use the event ULID as the key. This works in any order, also with `replay()`.

### Send an email one time

An email is a side effect. You cannot take it back. Thus send the receipt only one time, and only after the read models have the withdrawal:

```js
// src/consumers/90-ReceiptEmail.js
import { EventConsumer } from 'durable-events';
import MoneyWithdrawn from '../events/MoneyWithdrawn.js';
import { sendEmail } from '../email.js';

export default class ReceiptEmail extends EventConsumer {
    // replay() must not send the old receipts again.
    static replay = false;

    async handle(event) {
        if (event instanceof MoneyWithdrawn) {
            // The library can give an event again. With the event ULID as the key, the email service sends one email only.
            await sendEmail({ template: 'receipt', account: event.meta.aggregateUlid, amount: event.amount, idempotencyKey: event.meta.eventUlid });
        }
    }
}
```

`sendEmail()` is your own code. Why it works:

- `configure()` sorts the consumer files by name. Thus `90-ReceiptEmail.js` runs after `10-BalanceProjection.js` and `20-TransactionList.js`. If a read model fails, the delivery stops before the email.
- The event ULID is the same each time that the library gives the event. Use it as the idempotency key of the email service.
- `static replay = false` keeps the consumer out of `replay()`.

### Continue after a failure

A consumer can fail, for example when D1 is not available. The events are stored, and the event store knows which events the consumers did not get. The next `save()` of the account delivers them again. A cron trigger delivers them without a new `save()`:

```js
// src/index.js
import { ConsumerError, redeliver } from 'durable-events';

export default {
    async fetch(request) {
        try {
            // ... load, command, save(), as in the example.
        } catch (error) {
            if (error instanceof ConsumerError) {
                // The events are stored. toJSON() gives the data for a log, without the payloads.
                console.error(error.toJSON());
                return new Response(null, { status: 202 });
            }

            throw error;
        }
    },

    // A cron trigger in wrangler.jsonc: "triggers": { "crons": ["*/5 * * * *"] }
    async scheduled() {
        const { errors } = await redeliver();

        for (const { aggregateUlid, error } of errors) {
            console.error(aggregateUlid, error instanceof ConsumerError ? error.toJSON() : error);
        }
    },
};
```

A consumer that is not important, for example analytics, must not stop the other consumers:

```js
export default class Analytics extends EventConsumer {
    // If this consumer fails, the other consumers still get the events.
    // This consumer does not get these events again. Use replay() to repair its data.
    static independent = true;
}
```

Why it works: the event store keeps a delivery cursor for each aggregate. The cursor moves only after all consumers that are not independent get the events without an error. Thus, after an error of such a consumer, the next delivery gives the same events again. There is no queue to run. To see if deliveries wait, read `pendingDeliveries` from `env.EVENT_STORE.getByName('global').stats()`.

### Give each tenant its own event store

One Durable Object instance has limits: 10 GB of storage, a maximum number of requests each second, and one location. Divide the aggregates between instances:

```js
// One instance for each tenant.
const account = await AccountAggregateRoot.store(`tenant-${tenantId}`).load(accountUlid);
await account.deposit(500).save();
```

```js
// One instance for each account.
export default class AccountAggregateRoot extends AggregateRoot {
    static defaultStore = 'per-aggregate';
}
```

```js
// Keep all instances, and their data, in the EU.
configure({
    events: import.meta.glob('./events/*.js', { eager: true, import: 'default' }),
    consumers: import.meta.glob('./consumers/*.js', { eager: true, import: 'default' }),
    // Only the production build gets the jurisdiction.
    jurisdiction: import.meta.env.PROD ? 'eu' : undefined,
});
```

Local workerd does not support a jurisdiction: each call to the event store throws an error. Thus the code gives the jurisdiction only to the production build. Then `vite dev` and the tests work, but `vite preview` fails, because it runs the production build.

Why it works: each instance is a separate SQLite database with its own limits. A tenant cannot fill the storage of another tenant.

Each instance also has its own deliveries and its own history. Thus `redeliver()`, `replay()`, and `stats()` work on one instance: the `'global'` instance by default. For a tenant, give its name, for example `redeliver({ store: 'tenant-acme' })`. With a jurisdiction, get the instance for `stats()` with `env.EVENT_STORE.jurisdiction('eu').getByName('global')`. A Worker cannot list the instances of a binding. Thus a cron `redeliver()` and a `replay()` of all events are not possible for `'per-aggregate'` instances. For them, the next `save()` or `AccountAggregateRoot.redeliver(accountUlid)` delivers the events.

CAUTION: Select the instances and the jurisdiction before production. The library does not move stored events to another instance.

### Change an event without a migration

When the shape of an event changes, an upcaster changes each old payload when the library reads it. The stored payload stays the same:

```js
// src/events/MoneyDeposited.js
export default class MoneyDeposited {
    static upcasters = [
        // Version 1 to 2: the old events have no currency.
        (payload) => ({ currency: 'EUR', ...payload }),
    ];

    constructor(amount, currency) {
        this.amount = amount;
        this.currency = currency;
    }
}
```

Then give the currency in each new event, for example `new MoneyDeposited(amount, 'EUR')` in `deposit()`. Without it, `recordThat()` throws an error, because `undefined` is not a JSON value.

A renamed class keeps its stored events with `formerNames`:

```js
// src/events/MoneyWithdrawn.js (the old name was CashWithdrawn)
export default class MoneyWithdrawn {
    static formerNames = ['CashWithdrawn'];

    constructor(amount) {
        this.amount = amount;
    }
}
```

Why it works: the event store keeps the schema version of each event. The library runs only the missing upcasters, in `load()`, in each delivery, and in `replay()`. Thus `applyEvents()` and the consumers always get the current shape.

CAUTION: Older code cannot read a newer event: an event of a new class, of a new name, or of a newer schema version. Then `load()`, a delivery, and `replay()` fail with the code `UNKNOWN_EVENT`, for example after a rollback or during a gradual deployment. Add upcasters only at the end, and never remove one. See [Run and deploy](docs/reference.md#run-and-deploy).

### Add a read model for the old events

A new report needs all transactions since the first day. `replay()` gives the stored events to the new consumer, in the order of storage:

```js
import { env } from 'cloudflare:workers';
import { replay } from 'durable-events';
import MonthlyReport from './consumers/30-MonthlyReport.js';

// One part for each request: a request has limited time. Keep the cursor between the requests, for example in KV.
const after = Number(await env.KV.get('monthly-report-cursor') ?? 0);
const { lastSequence, events } = await replay({ consumers: [MonthlyReport], after, limit: 1000 });

await env.KV.put('monthly-report-cursor', String(lastSequence));
// If events is less than 1000, the replay is complete.
```

Why it works: the event store keeps each event, with a sequence number. Thus a read model that starts today can get the full history. `replay()` reads one event store instance, the `'global'` instance by default.

The new consumer is in `src/consumers/`. Thus it also gets the new events of each `save()` during the replay. It can get an event two times, and an older event after a newer event. Make it safe for any order: use the event ULID as the key, as `TransactionList` does.

CAUTION: Do not fill a row with a next-version check, as in `BalanceProjection`, with `replay()` while the Worker runs. A new event can come before the replay gives the older events of its aggregate. Then the row stops at an old version, and it ignores all later events.

### Erase a customer

Events are permanent, but personal data must be erasable. `forget()` erases the payloads of all events of an aggregate. Then it calls `forget()` of each consumer:

```js
await AccountAggregateRoot.forget(accountUlid);
```

```js
// src/consumers/10-BalanceProjection.js
export default class BalanceProjection extends EventConsumer {
    // ... handle(), as in the example.

    async forget(aggregateUlid) {
        await env.DB.prepare('DELETE FROM balances WHERE ulid = ?').bind(aggregateUlid).run();
    }
}
```

Each consumer that keeps data of the aggregate needs its own `forget()`. For example, `TransactionList` needs a `forget()` with `DELETE FROM transactions WHERE account_ulid = ?`.

After `forget()`, `load()` and `save()` of the account throw an error with the code `AGGREGATE_FORGOTTEN`, and `replay()` does not give its events.

Why it works: the event store erases only the payloads. It keeps the versions, and it keeps the ULID in a list of forgotten aggregates. Thus nobody can start the aggregate again with the same ULID. Never put secrets, for example passwords or tokens, in an event. For more about personal data in events, read [Secrets and personal data](docs/reference.md#secrets-and-personal-data).

### Test a rule without a database

`fromHistory()` makes an aggregate from given events, in memory. `unsavedEvents` shows the events that a command records:

```js
// test/AccountAggregateRoot.test.js
import { expect, it } from 'vitest';
import { ulid } from 'durable-events';
// fromHistory() needs configure().
import '../src/event-sourcing.js';
import AccountAggregateRoot from '../src/aggregates/AccountAggregateRoot.js';
import MoneyDeposited from '../src/events/MoneyDeposited.js';
import MoneyWithdrawn from '../src/events/MoneyWithdrawn.js';

it('records a withdrawal', () => {
    // Given
    const account = AccountAggregateRoot.fromHistory(ulid(), [new MoneyDeposited(100)]);

    // When
    account.withdraw(30);

    // Then
    expect(account.unsavedEvents).toHaveLength(1);
    expect(account.unsavedEvents[0]).toBeInstanceOf(MoneyWithdrawn);
    expect(account.balance).toBe(70);
});

it('rejects a withdrawal above the balance', () => {
    const account = AccountAggregateRoot.fromHistory(ulid(), [new MoneyDeposited(100)]);

    expect(() => account.withdraw(150)).toThrow('The balance is too low.');
    expect(account.unsavedEvents).toEqual([]);
});
```

Why it works: the state of an aggregate comes only from its events. Thus the given events are a full test setup. The tests run in the Workers runtime, with `@cloudflare/vitest-plugin` (see [Testing your aggregates](docs/reference.md#testing-your-aggregates)).

## Learn more

- [Reference](docs/reference.md): all options and members, the delivery rules, the errors and their codes, the limits, and the deployment.
- [CHANGELOG.md](CHANGELOG.md): the changes and the upgrade steps of each version.
- [Design log](docs/syntax-plan.md): why the API has this form.

To run the tests of this library, use `npm test`.

## License

MIT. See [LICENSE](LICENSE).
