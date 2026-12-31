import { makeDraft, type Draft, type Edit } from "./draft"
import { deleteOthers, getAll, openDb, write } from "./idb"
import { Pool, type SyncAction } from "./pool"
import type {
  Change,
  FieldsOf,
  ModelName,
  MutationArgs,
  MutationName,
  QuerySpec,
  Row,
  RowOf,
} from "./types"

/**
 * A sync engine after Linear's (see README.md):
 *
 * - All of a user's rows live in the object pool and in IndexedDB. A start
 *   renders from IndexedDB at once and catches up from the last sync id it
 *   has; only the very first start (or a new schema) waits for a bootstrap.
 * - The server numbers every change (`sync_actions`). Realtime pokes the
 *   engine, which fetches everything after its last sync id, in order.
 * - Edits are transactions: their changes show in the pool in the same
 *   tick, they are stored in IndexedDB and sent in batches, in order. A
 *   failed one is rolled back; a confirmed one stays laid over the pool
 *   until the sync action carrying its effect has arrived, so nothing
 *   flickers back. Transactions survive a reload or a lost connection and
 *   are sent later; a tab sends its own, and those of tabs that were closed.
 *
 * - Lazy models are not bootstrapped: queries (`queryRows`) load the rows
 *   a screen needs from a server view. Sync actions keep the loaded rows
 *   current and never bring others; a server that leaves them out of the
 *   delta names the model (`DeltaPage.changed`), and the shown queries of
 *   it are fetched again.
 * - An ordinary model may be partial too: the server bootstraps and sends
 *   the rows the app works with, and a query loads any other one.
 * - A new version of the app that syncs other columns loads only the models
 *   that changed (`signatures`); unsent edits survive it.
 *
 * This file knows nothing of the app: the models and how to talk to the
 * server come in through `EngineConfig`.
 */

/** What the engine needs from the app. */
export type EngineConfig = {
  /** IndexedDB name; one database per user. */
  name: string
  /**
   * Bump to load every model again, when it is not about columns (other
   * rows became readable). Unsent edits stay.
   */
  schemaVersion: number
  /**
   * Per model what its cached rows depend on, e.g. its columns
   * (`supabaseSource` gives them). A model whose signature differs from the
   * one its cache was written with is loaded again, the others are not.
   */
  signatures?: { readonly [M in ModelName]?: string }
  models: readonly ModelName[]
  /** Models loaded only by queries, not by the bootstrap. */
  lazy?: readonly ModelName[]
  /** Every row of `models` the user may read, and the sync id they are as of. */
  bootstrap(
    models: readonly ModelName[]
  ): Promise<{ lastSyncId: number; rows: Record<string, Row[]> }>
  /**
   * The rows of `model` that `source` returns for `params` (column = value),
   * and a sync id they are at least as new as (read before the rows).
   */
  query?(
    model: ModelName,
    source: string,
    params: Record<string, unknown>
  ): Promise<{ syncId: number; rows: Row[] }>
  /**
   * Sync actions after `syncId`, oldest first, at most `limit`. A page
   * shorter than `limit` means there are no more. The server may compact
   * them (only the newest action of each row), as long as the last action
   * of a page is the newest one up to its id. `{ reset: true }` says the
   * client is too far behind: the engine bootstraps again instead.
   */
  delta(
    syncId: number,
    limit: number
  ): Promise<SyncAction[] | DeltaPage | DeltaReset>
  /** Calls `poke` when there may be new sync actions; returns the unsubscribe. */
  subscribe(poke: () => void): () => void
  /**
   * Sends transactions to the server, which runs them in order. Throws when
   * the server could not be reached (they are sent again later).
   */
  send(
    batch: { name: string; args: unknown[] }[]
  ): Promise<{ error?: string; syncId: number }[]>
  /** A transaction failed that no caller waits for (e.g. sent after a reload). */
  onError(name: string, error: string): void
}

/** `EngineConfig.delta`'s answer when catching up would cost more than a bootstrap. */
export type DeltaReset = { reset: true }

/**
 * A page that leaves out actions: `syncId` is how far it got (its last
 * action may be older), `changed` the models it left actions out of.
 */
export type DeltaPage = {
  actions: SyncAction[]
  syncId: number
  changed?: readonly string[]
}

/**
 * How the engine is doing, for the app to show. "offline" and "failed" also
 * stand before the first load is done (`isReady` false); the engine keeps
 * trying by itself in either.
 */
export type SyncStatus = "loading" | "ready" | "offline" | "failed"

/** An edit: the server mutation (`name`, `args`) and its optimistic changes. */
type Transaction = {
  id: string
  /** The tab that sends it. */
  tab: string
  name: string
  args: unknown[]
  changes: Change[]
  /** Set once the server ran it; done once the pool has this sync id. */
  syncId?: number
}

/** A query's state; `ids` is null until it was fetched once. */
type QueryState = {
  ids: Set<string> | null
  version: number
  watchers: number
  loading: Promise<void> | null
  spec: QuerySpec<ModelName> | null
  cache?: { at: string; rows: Row[] }
}

/** The cache's record of what its rows were written with (META, "schema"). */
type CacheSchema = {
  version: number
  signatures: Record<string, string>
  /**
   * Models loaded later than the rest of the cache: their rows are as of
   * this sync id, and older actions must not be applied to them. They may
   * lack the columns the model was loaded again for.
   */
  asOf: Record<string, number>
}

const META = "_meta"
const SCHEMA = "schema"
const QUERY_PREFIX = "query:"
/** Fetches of a query whose rows came back older than the pool. */
const QUERY_ATTEMPTS = 3
const TRANSACTIONS = "_transactions"
const DELTA_LIMIT = 1000
/** Transactions per request; the rest go in the next one. */
export const BATCH_LIMIT = 100
const RETRY_MS = [1000, 2000, 5000, 10_000, 30_000]
/** A failed request tells the user only once it failed again. */
const FAILURES_SHOWN = 2
/** Pokes are collected this long, and refetches of queries after changes. */
const POKE_MS = 50
const REFETCH_MS = 1000
/** Saved edits `undo` can take back. */
const UNDO_LIMIT = 100

export class SyncEngine {
  readonly pool: Pool
  /** Resolves once the pool holds data (from IndexedDB or a bootstrap). */
  readonly ready: Promise<void>
  isReady = false

  private db: IDBDatabase | null = null
  private lastSyncId = 0
  private asOf: Record<string, number> = {}
  private lazy: ReadonlySet<string>
  /** Failed requests in a row, and what they say. */
  private failures = 0
  private problem: "offline" | "failed" | null = null
  private tab = crypto.randomUUID()
  private transactions: Transaction[] = []
  private waiting = new Map<string, (error: string | undefined) => void>()
  private sending = false
  private stopped = false
  private retries = 0
  private retryTimer: ReturnType<typeof setTimeout> | undefined
  private pokeTimer: ReturnType<typeof setTimeout> | undefined
  private catchingUp: Promise<void> | null = null
  private catchUpAgain = false
  private cleanup: (() => void)[] = []
  private queries = new Map<string, QueryState>()
  /** One draft per row, as Linear has one model object per row. */
  private drafts = new Map<string, Draft>()
  /** Saved edits of this tab, newest last, for `undo`; undone ones for `redo`. */
  private done: Edit[] = []
  private undone: Edit[] = []
  private replaying = false
  private refetchTimer: ReturnType<typeof setTimeout> | undefined
  private refetch = new Set<QueryState>()

  constructor(private config: EngineConfig) {
    this.pool = new Pool(config.models)
    this.lazy = new Set(config.lazy)
    let markReady!: () => void
    this.ready = new Promise((resolve) => (markReady = resolve))
    void this.start().then(() => {
      this.isReady = true
      this.pool.touch()
      markReady()
    })
  }

  /**
   * Makes an edit: applies `changes` to the pool now and sends the server
   * mutation `name(...args)` behind it. Resolves to the error message once
   * it failed (and was rolled back), or undefined once the server ran it.
   */
  commit<N extends MutationName>(
    name: N,
    args: MutationArgs<N>,
    changes: Change[]
  ) {
    const tx: Transaction = {
      id: crypto.randomUUID(),
      tab: this.tab,
      name,
      args,
      changes,
    }
    this.transactions.push(tx)
    this.pool.push(tx.id, changes)
    void this.store([tx])
    const result = new Promise<string | undefined>((resolve) =>
      this.waiting.set(tx.id, resolve)
    )
    queueMicrotask(() => void this.flush())
    return result
  }

  /**
   * A draft of a row in the pool: assign fields, then `save()` (see
   * `draft.ts`). Throws when the pool has no such row.
   */
  draft<M extends ModelName>(model: M, id: string): Draft<RowOf<M>> {
    if (!this.pool.get(model, id))
      throw new Error(`No ${model} row ${id} in the pool.`)
    const key = `${model}:${id}`
    let draft = this.drafts.get(key)
    if (!draft) {
      draft = makeDraft(this, model, id, false) as Draft
      this.drafts.set(key, draft)
    }
    return draft as Draft<RowOf<M>>
  }

  /** Called by a draft's `save()`: the edit, for `undo`, unless it fails. */
  remember(edit: Edit, result: Promise<string | undefined>) {
    if (this.replaying) return
    this.done.push(edit)
    if (this.done.length > UNDO_LIMIT) this.done.shift()
    this.undone = []
    this.forgetIfFailed(edit, result)
  }

  /** An edit that was rolled back has nothing to take back or make again. */
  private forgetIfFailed(edit: Edit, result: Promise<string | undefined>) {
    void result.then((error) => {
      if (!error) return
      this.done = this.done.filter((e) => e !== edit)
      this.undone = this.undone.filter((e) => e !== edit)
    })
    return result
  }

  /** Whether `undo` / `redo` has an edit to take back or make again. */
  get canUndo() {
    return this.done.length > 0
  }
  get canRedo() {
    return this.undone.length > 0
  }

  /**
   * Takes back this tab's last saved edit, as a new transaction: the old
   * values are saved again (a created row is deleted). Deletes can't be
   * undone. Resolves like `save()`; undefined when there is nothing to undo.
   */
  undo() {
    const edit = this.done.pop()
    if (!edit) return Promise.resolve(undefined)
    this.undone.push(edit)
    return this.forgetIfFailed(
      edit,
      this.replay(edit.model, edit.id, edit.before)
    )
  }

  /** Makes the last undone edit again. */
  redo() {
    const edit = this.undone.pop()
    if (!edit) return Promise.resolve(undefined)
    this.done.push(edit)
    return this.forgetIfFailed(
      edit,
      this.replay(edit.model, edit.id, edit.after)
    )
  }

  /** Saves `fields` on a row (null deletes it) without remembering it. */
  private replay(model: string, id: string, fields: Record<string, unknown> | null) {
    this.replaying = true
    try {
      if (!this.pool.get(model as ModelName, id) && fields)
        return makeDraft(this, model, id, true, { ...fields }).save()
      if (!this.pool.get(model as ModelName, id)) return Promise.resolve(undefined)
      const draft = this.draft(model as ModelName, id) as unknown as Record<string, unknown> & Draft
      if (!fields) return draft.delete()
      for (const [k, v] of Object.entries(fields)) draft[k] = v
      return draft.save()
    } finally {
      this.replaying = false
    }
  }

  /**
   * A new row as a draft: not in the pool until `save()` inserts it. The id
   * is `fields.id` or a new UUID.
   */
  create<M extends ModelName>(
    model: M,
    fields: Partial<FieldsOf<M>> & { id?: string } = {}
  ): Draft<RowOf<M>> {
    const id = typeof fields.id === "string" ? fields.id : crypto.randomUUID()
    return makeDraft<RowOf<M>>(this, model, id, true, fields)
  }

  /**
   * The rows of a query (see `QuerySpec`), from the pool; the same array
   * until they change. Undefined until it was fetched once (here or in an
   * earlier visit): call `loadQuery` or `watchQuery` to fetch it.
   */
  queryRows<M extends ModelName>(spec: QuerySpec<M>): RowOf<M>[] | undefined {
    const state = this.queries.get(queryKey(spec))
    if (!state?.ids) return undefined
    const at = `${this.pool.version(spec.model)}:${state.version}`
    if (state.cache?.at === at) return state.cache.rows as RowOf<M>[]
    let rows: RowOf<M>[]
    if (spec.filter) rows = this.pool.rows(spec.model).filter(spec.filter)
    else {
      rows = []
      for (const id of state.ids) {
        const row = this.pool.get(spec.model, id)
        if (row) rows.push(row)
      }
    }
    if (spec.sort) rows = [...rows].sort(spec.sort)
    state.cache = { at, rows: rows as Row[] }
    return rows
  }

  /**
   * Fetches a query and adds its rows to the pool. One fetch per query at a
   * time: a call while one runs gets that one. Rejects when it fails and
   * the query has no rows from before.
   */
  loadQuery<M extends ModelName>(spec: QuerySpec<M>): Promise<void> {
    const state = this.queryState(spec)
    state.loading ??= this.fetchQuery(state, spec)
      .catch((e) => {
        // Offline: the rows from before stay.
        if (!state.ids) throw e
        console.error("sync query failed", e)
      })
      .finally(() => {
        state.loading = null
      })
    return state.loading
  }

  /**
   * Keeps a query fresh while it is shown: fetches it now and, for a query
   * without `filter`, again whenever its model changes. Returns the stop.
   */
  watchQuery<M extends ModelName>(spec: QuerySpec<M>) {
    const state = this.queryState(spec)
    state.watchers++
    this.loadQuery(spec).catch((e) => console.error("sync query failed", e))
    return () => void state.watchers--
  }

  /** Fetches what changed on the server now (e.g. after a server action). */
  sync() {
    return this.catchUp()
  }

  /** Whether edits are waiting to be sent or confirmed. */
  get pending() {
    return this.transactions.length > 0
  }

  /** See `SyncStatus`; pool subscribers hear of changes. */
  get status(): SyncStatus {
    return this.problem ?? (this.isReady ? "ready" : "loading")
  }

  /** The IndexedDB name. */
  get name() {
    return this.config.name
  }

  stop() {
    this.stopped = true
    clearTimeout(this.retryTimer)
    clearTimeout(this.refetchTimer)
    clearTimeout(this.pokeTimer)
    for (const c of this.cleanup) c()
    this.db?.close()
  }

  private async start() {
    const { name, models } = this.config
    // Another user's cache has no business on this device.
    void deleteOthers(name.slice(0, name.lastIndexOf(":") + 1), name).catch(
      () => {}
    )
    this.holdTabLock()

    try {
      this.db = await openDb(
        name,
        [...models, META, TRANSACTIONS],
        forgetSignatures
      )
      const db = this.db
      // A newer version in another tab waits until every older one lets go:
      // give way and run from memory, instead of blocking it forever.
      db.onversionchange = () => {
        db.close()
        if (this.db === db) this.db = null
      }
    } catch {
      // Private mode, blocked storage or an older tab holding the cache:
      // run from memory only.
      this.db = null
    }

    const cached = await this.readCache().catch(() => null)
    if (cached && cached.fresh.length === models.length) {
      this.pool.load(cached.rows)
      this.lastSyncId = cached.lastSyncId
      this.asOf = cached.asOf
      this.restoreQueries(cached.queries)
    } else await this.bootstrap(cached)
    await this.adopt()
    this.subscribe()
    void this.catchUp()
    void this.flush()
  }

  /**
   * The cache as far as it can be used: the rows of the models in `fresh`.
   * Null without one (first visit, other `schemaVersion`).
   */
  private async readCache() {
    const db = this.db
    if (!db) return null
    const records = await getAll<{ id: string } & Record<string, unknown>>(
      db,
      META
    )
    // Written with the bootstrap: without them the stores are not complete.
    const meta = records.find((r) => r.id === "meta")
    const schema = records.find((r) => r.id === SCHEMA) as
      | (CacheSchema & { id: string })
      | undefined
    if (!meta || schema?.version !== this.config.schemaVersion) return null
    const signatures = this.signatures()
    const fresh = this.config.models.filter(
      (m) => schema.signatures[m] === signatures[m]
    )
    const rows: Record<string, Row[]> = {}
    await Promise.all(fresh.map(async (m) => (rows[m] = await getAll(db, m))))
    const queries = records.filter(
      (r) =>
        r.id.startsWith(QUERY_PREFIX) &&
        (fresh as string[]).includes(modelOfKey(queryKeyOf(r.id)))
    ) as { id: string; ids: string[] }[]
    return {
      fresh,
      rows,
      queries,
      lastSyncId: meta.lastSyncId as number,
      asOf: schema.asOf,
    }
  }

  private restoreQueries(queries: { id: string; ids: string[] }[]) {
    for (const { id, ids } of queries)
      Object.assign(this.queryState(null, queryKeyOf(id)), { ids: new Set(ids) })
  }

  private signatures() {
    const given = (this.config.signatures ?? {}) as Record<string, string>
    return Object.fromEntries(
      this.config.models.map((m) => [m, given[m] ?? ""])
    )
  }

  /**
   * Takes over stored transactions whose tab is gone (reloaded or closed).
   * Those of tabs still open stay theirs.
   */
  private async adopt() {
    if (!this.db) return
    const stored = await getAll<Transaction>(this.db, TRANSACTIONS).catch(
      () => []
    )
    const held = new Set(
      ((await navigator.locks?.query())?.held ?? []).map((l) => l.name)
    )
    const mine = stored.filter((tx) => !held.has(lockName(tx.tab)))
    for (const tx of mine) {
      tx.tab = this.tab
      this.transactions.push(tx)
      this.pool.push(tx.id, tx.changes)
    }
    await this.store(mine)
  }

  /** Held as long as this tab lives, so other tabs know it is open. */
  private holdTabLock() {
    void navigator.locks?.request(
      lockName(this.tab),
      () => new Promise<void>(() => {})
    )
  }

  /**
   * Loads the models the cache has no usable rows of (all without one) and
   * writes them to it.
   */
  private async bootstrap(
    cached: Awaited<ReturnType<SyncEngine["readCache"]>>
  ) {
    const fresh: string[] = cached?.fresh ?? []
    const stale = this.config.models.filter((m) => !fresh.includes(m))
    const load = stale.filter((m) => !this.lazy.has(m))
    let loaded: { lastSyncId: number; rows: Record<string, Row[]> }
    // Retried until it works: without it there is nothing to show.
    for (let attempt = 0; ; attempt++) {
      try {
        loaded = load.length
          ? await this.config.bootstrap(load)
          : { lastSyncId: cached?.lastSyncId ?? 0, rows: {} }
        this.worked()
        break
      } catch (e) {
        console.error("sync bootstrap failed", e)
        this.failed(e)
        await sleep(retryDelay(attempt))
      }
    }
    this.pool.load({ ...cached?.rows, ...loaded.rows })
    if (cached) {
      // The rest of the cache is older: catching up starts where it is.
      this.lastSyncId = cached.lastSyncId
      this.asOf = { ...cached.asOf }
      for (const m of load) this.asOf[m] = loaded.lastSyncId
      this.restoreQueries(cached.queries)
    } else this.lastSyncId = loaded.lastSyncId
    // Storing many rows takes a while: the page shows them first.
    void this.ready.then(() => setTimeout(() => void this.persist(stale), 0))
  }

  /**
   * Bootstraps again while running, when the server says this client is
   * too far behind (`DeltaReset`), like Replicache's `clear` patch: the
   * pool gets the server's rows, the edits not confirmed yet stay laid over
   * them, and nothing reloads. Lazy models are emptied and the shown
   * queries fetched again, since the actions that kept them current were
   * skipped. A failure is thrown to `catchUp`; the next poke tries again.
   */
  private async reset() {
    const { models } = this.config
    const { lastSyncId, rows } = await this.config.bootstrap(
      models.filter((m) => !this.lazy.has(m))
    )
    this.pool.load(rows)
    this.lastSyncId = lastSyncId
    this.asOf = {}
    this.completeConfirmed()
    for (const state of this.queries.values()) {
      state.ids = null
      state.version++
    }
    void this.persist(models)
    for (const state of this.queries.values())
      if (state.watchers > 0 && state.spec)
        this.loadQuery(state.spec).catch((e) =>
          console.error("sync query failed", e)
        )
  }

  private subscribe() {
    const poke = () => this.poke()
    const online = () => {
      poke()
      void this.flush()
    }
    const offline = () => this.failed(null)
    const visible = () => document.visibilityState === "visible" && online()
    window.addEventListener("online", online)
    window.addEventListener("offline", offline)
    document.addEventListener("visibilitychange", visible)
    const unsubscribe = this.config.subscribe(poke)
    this.cleanup.push(() => {
      unsubscribe()
      window.removeEventListener("online", online)
      window.removeEventListener("offline", offline)
      document.removeEventListener("visibilitychange", visible)
    })
  }

  /**
   * Catches up in a moment. Pokes in between change nothing: waiting for a
   * quiet moment would put it off as long as someone keeps writing.
   */
  private poke(delay = POKE_MS) {
    if (this.stopped) return
    this.pokeTimer ??= setTimeout(() => {
      this.pokeTimer = undefined
      void this.catchUp()
    }, delay)
  }

  private worked() {
    this.failures = 0
    if (!this.problem) return
    this.problem = null
    this.pool.touch([])
  }

  /** A request failed (null: the browser says it is offline). */
  private failed(e: unknown) {
    this.failures++
    const offline = e === null || !navigator.onLine
    if (!offline && this.failures < FAILURES_SHOWN) return
    const message = e instanceof Error ? e.message : String((e as { message?: unknown } | null)?.message)
    const problem =
      offline || /fetch|network|load failed/i.test(message)
        ? "offline"
        : "failed"
    if (problem === this.problem) return
    this.problem = problem
    this.pool.touch([])
  }

  /** Applies every sync action after `lastSyncId`; one run at a time. */
  private catchUp(): Promise<void> {
    if (this.catchingUp) {
      this.catchUpAgain = true
      return this.catchingUp
    }
    this.catchingUp = (async () => {
      try {
        // A server that keeps asking for one would bootstrap forever.
        let resets = 0
        do {
          this.catchUpAgain = false
          for (;;) {
            const answer = await this.config.delta(this.lastSyncId, DELTA_LIMIT)
            if ("reset" in answer) {
              if (resets++) throw new Error("delta asked for a reset again")
              await this.reset()
              continue
            }
            const page = Array.isArray(answer)
              ? {
                  actions: answer,
                  syncId: answer.at(-1)?.id ?? this.lastSyncId,
                }
              : answer
            if (page.syncId > this.lastSyncId) await this.applyPage(page)
            if (page.actions.length < DELTA_LIMIT) break
          }
        } while (this.catchUpAgain)
        this.worked()
      } catch (e) {
        console.error("sync catch-up failed", e)
        this.failed(e)
        this.poke(retryDelay(this.failures - 1))
      } finally {
        this.catchingUp = null
      }
    })()
    return this.catchingUp
  }

  private async applyPage({ actions, syncId, changed = [] }: DeltaPage) {
    // Together: the page is told once, and an edit never shows twice.
    const touched = this.pool.batch(() => {
      const touched = this.pool.apply(
        actions.filter((a) => a.id > (this.asOf[a.model] ?? 0) && this.keeps(a))
      )
      this.lastSyncId = syncId
      this.completeConfirmed()
      return touched
    })
    this.refetchQueries(new Set(actions.map((a) => a.model)), new Set(changed))
    const db = this.db
    if (!db) return
    await write(db, [...touched.keys(), META], (store) => {
      for (const [model, ids] of touched)
        for (const id of ids) {
          const row = this.pool.baseRow(model, id)
          if (row) store(model).put(row)
          else store(model).delete(id)
        }
      store(META).put({ id: "meta", lastSyncId: this.lastSyncId })
    }).catch((e) => console.error("sync cache write failed", e))
  }

  /**
   * Whether an action's row belongs in the pool: any row of an ordinary
   * model; of a lazy one those already loaded, and new ones that a shown
   * query asks for.
   */
  private keeps(a: SyncAction) {
    if (!this.lazy.has(a.model) || this.pool.baseRow(a.model, a.model_id))
      return true
    const row = a.data
    return (
      !!row &&
      Array.from(this.queries.values()).some(
        (q) =>
          q.watchers > 0 &&
          q.spec?.model === a.model &&
          q.spec.filter?.(row as never)
      )
    )
  }

  /** Drops the transactions whose effect has arrived as a sync action. */
  private completeConfirmed() {
    const done = this.transactions.filter(
      (tx) => tx.syncId !== undefined && tx.syncId <= this.lastSyncId
    )
    if (!done.length) return
    this.transactions = this.transactions.filter((tx) => !done.includes(tx))
    this.pool.batch(() => {
      for (const tx of done) this.pool.drop(tx.id)
    })
    void this.unstore(done)
  }

  /** Sends the transactions not sent yet, in order, as batches. */
  private async flush() {
    if (this.sending) return
    const batch = this.transactions
      .filter((tx) => tx.syncId === undefined && tx.tab === this.tab)
      .slice(0, BATCH_LIMIT)
    if (!batch.length) return

    this.sending = true
    let results
    try {
      results = await this.config.send(
        batch.map(({ name, args }) => ({ name, args }))
      )
      this.retries = 0
      this.worked()
    } catch (e) {
      // Offline or the server is down: the batch stays and goes again later.
      this.sending = false
      this.failed(e)
      clearTimeout(this.retryTimer)
      this.retryTimer = setTimeout(
        () => void this.flush(),
        retryDelay(this.retries++)
      )
      return
    }
    this.sending = false

    const failed: Transaction[] = []
    this.pool.batch(() => batch.forEach((tx, i) => {
      const { error, syncId } = results[i] ?? { error: "Keine Antwort." }
      const resolve = this.waiting.get(tx.id)
      this.waiting.delete(tx.id)
      if (error) {
        failed.push(tx)
        this.pool.drop(tx.id)
        if (resolve) resolve(error)
        else this.config.onError(tx.name, error)
      } else {
        tx.syncId = syncId
        resolve?.(undefined)
      }
    }))
    this.transactions = this.transactions.filter((tx) => !failed.includes(tx))
    void this.unstore(failed)
    void this.store(batch.filter((tx) => !failed.includes(tx)))
    this.completeConfirmed()
    if (this.transactions.some((tx) => tx.syncId !== undefined))
      void this.catchUp()
    // The rest of the queue, and edits made while this batch was on its way.
    void this.flush()
  }

  private queryState(spec: QuerySpec<ModelName> | null, key = queryKey(spec!)) {
    let state = this.queries.get(key)
    if (!state) {
      state = { ids: null, version: 0, watchers: 0, loading: null, spec: null }
      this.queries.set(key, state)
    }
    state.spec ??= spec
    return state
  }

  private async fetchQuery(state: QueryState, spec: QuerySpec<ModelName>) {
    if (!this.config.query) throw new Error("EngineConfig.query is missing.")
    // Before the pool is loaded, `merge` cannot tell which rows it has.
    await this.ready
    let result, newer
    for (let attempt = 1; ; attempt++) {
      result = await this.config.query(spec.model, spec.source, spec.params ?? {})
      // Rows older than the pool could bring back one it has seen deleted
      // since; fetch again (the next one is newer).
      newer = result.syncId >= this.lastSyncId
      if (newer || attempt === QUERY_ATTEMPTS) break
    }
    const ids = new Set(result.rows.map((r) => r.id))
    // The pool may have missed changes of rows only queries ask for (a lazy
    // model's, or those a server leaves out of the bootstrap and the delta):
    // a newer answer replaces what it has.
    const gone = newer ? this.goneFrom(state, spec, ids) : []
    const added = this.pool.merge(spec.model, result.rows, newer, gone)
    state.ids = ids
    state.version++
    this.pool.touch([spec.model])
    const db = this.db
    if (!db) return
    await write(db, [spec.model, META], (store) => {
      for (const r of added) store(spec.model).put(r)
      for (const id of gone) store(spec.model).delete(id)
      store(META).put({
        id: QUERY_PREFIX + queryKey(spec),
        ids: Array.from(state.ids!),
      })
    }).catch((e) => console.error("sync cache write failed", e))
  }

  /**
   * The rows a query had before and its new answer lacks: deleted on the
   * server, unless another shown query still has them.
   */
  private goneFrom(
    state: QueryState,
    spec: QuerySpec<ModelName>,
    ids: Set<string>
  ) {
    const had = new Set(state.ids)
    if (spec.filter)
      for (const r of this.pool.baseRows(spec.model))
        if (spec.filter(r as never)) had.add(r.id)
    const others = Array.from(this.queries.values()).filter(
      (q) => q !== state && q.watchers > 0 && q.spec?.model === spec.model
    )
    return Array.from(had).filter(
      (id) => !ids.has(id) && !others.some((q) => q.ids?.has(id))
    )
  }

  /**
   * Fetches again the shown queries whose answer may have changed: those
   * without `filter` (the client can't tell), and all of a model the delta
   * left actions out of (`left`). At most once per REFETCH_MS.
   */
  private refetchQueries(changed: Set<string>, left: Set<string>) {
    for (const q of this.queries.values()) {
      const model = q.spec?.model
      if (!model || q.watchers === 0) continue
      if (left.has(model) || (changed.has(model) && !q.spec!.filter))
        this.refetch.add(q)
    }
    if (!this.refetch.size) return
    this.refetchTimer ??= setTimeout(() => {
      this.refetchTimer = undefined
      const due = Array.from(this.refetch)
      this.refetch.clear()
      for (const q of due)
        if (q.watchers > 0)
          this.loadQuery(q.spec!).catch((e) =>
            console.error("sync query failed", e)
          )
    }, REFETCH_MS)
  }

  /** Writes `models` to the cache as the pool has them now. */
  private async persist(models: readonly string[]) {
    const db = this.db
    if (!db) return
    const schema: CacheSchema = {
      version: this.config.schemaVersion,
      signatures: this.signatures(),
      asOf: this.asOf,
    }
    await write(db, [...models, META], (store) => {
      // The stored results of queries follow: those of old rows are gone.
      store(META).clear()
      for (const m of models) {
        store(m).clear()
        for (const r of this.pool.baseRows(m)) store(m).put(r)
      }
      store(META).put({ id: "meta", lastSyncId: this.lastSyncId })
      store(META).put({ id: SCHEMA, ...schema })
      for (const [key, { ids }] of this.queries)
        if (ids)
          store(META).put({ id: QUERY_PREFIX + key, ids: Array.from(ids) })
    }).catch((e) => console.error("sync cache write failed", e))
  }

  private async store(txs: Transaction[]) {
    if (!this.db || !txs.length) return
    await write(this.db, [TRANSACTIONS], (store) => {
      for (const tx of txs) store(TRANSACTIONS).put(tx)
    }).catch(() => {})
  }

  private async unstore(txs: Transaction[]) {
    if (!this.db || !txs.length) return
    await write(this.db, [TRANSACTIONS], (store) => {
      for (const tx of txs) store(TRANSACTIONS).delete(tx.id)
    }).catch(() => {})
  }
}

const lockName = (tab: string) => `sync-tab:${tab}`

const retryDelay = (attempt: number) =>
  RETRY_MS[Math.min(attempt, RETRY_MS.length - 1)]

/** New stores are empty: a signature left from an earlier one would hide it. */
function forgetSignatures(t: IDBTransaction, created: string[]) {
  const meta = t.objectStore(META)
  const req = meta.get(SCHEMA)
  req.onsuccess = () => {
    const schema = req.result as CacheSchema | undefined
    if (!schema) return
    for (const m of created) delete schema.signatures[m]
    meta.put(schema)
  }
}

const queryKeyOf = (id: string) => id.slice(QUERY_PREFIX.length)
/** The model a query key starts with (see `queryKey`). */
const modelOfKey = (key: string) => (JSON.parse(key) as [string])[0]

/** A query's identity: model, source and params (in key order). */
export function queryKey(spec: QuerySpec<ModelName>) {
  const params = Object.entries(spec.params ?? {}).sort(([a], [b]) =>
    a < b ? -1 : 1
  )
  return JSON.stringify([spec.model, spec.source, params])
}
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms))
