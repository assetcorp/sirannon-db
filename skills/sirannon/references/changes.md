# Change subscriptions, live queries, and hooks

## Reacting to row changes

```ts
await db.watch('orders')
const subscription = db.on('orders').subscribe(event => handle(event), { onError: error => log(error) })
```

- Execute `db.watch(table)` before the subscription and before the writes that it has to see.
- After the app renames a watched table, subscribe with `db.on` to the new name, because Sirannon records the later changes under that name.
- Sirannon never awaits the callback, so chain the work onto one promise when each change has to finish before the next starts.
- Sirannon delivers a delete with `row` set to `{}` and the old row in `oldRow`. With `.filter(...)`, Sirannon reports a row that enters the filtered set as an insert and a row that leaves it as a delete.
- `onError` and `subscribe<T>` exist from 0.3.1 onwards.

## Keeping a result current

Use `db.live(sql, params)` when the app needs the current rows, and a subscription when it needs each event. A live query watches the tables that its statement reads:

```ts
const live = await db.live<Order>('SELECT id, total FROM orders WHERE status = ?', ['pending'])
live.subscribe(() => {
  const state = live.getState()
  if (state.status === 'ready') render(state.rows)
})
```

Call `await live.close()` when the app stops showing the view.

In React, use `useLiveQuery(db, sql, params)` from `@delali/sirannon-db/react`, which uses `react` as a peer package. Through the client SDK, pass a registered read and its arguments in place of the SQL.

## Hooks and metrics

- Pass hooks for every database as `new Sirannon({ hooks })`, or add them to one database with `db.onBeforeQuery` and `db.onAfterQuery`.
- Keep `onBeforeQuery` synchronous, and throw `new HookDeniedError('onBeforeQuery', reason)` to refuse a statement. The server returns status 403 for that refusal.
- Sirannon calls `onAfterQuery` without awaiting it, and only for a statement that no hook refused.
- Pass metrics callbacks as `new Sirannon({ metrics })`.
