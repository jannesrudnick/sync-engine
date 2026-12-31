/**
 * The object pool: every row of every synced model, in memory.
 *
 * Three layers, like Linear's: `base` is what the server confirmed
 * (bootstrap plus sync actions), the pending transactions are laid over it
 * in order, and on top are the unsaved edits of drafts (fields assigned but
 * not saved yet). What views read (`get`, `rows`) is all three, so an edit
 * shows everywhere the moment a field is assigned. A sync action for a row with a pending change rebases it: the new
 * server state goes into base and the change is applied on top again. A
 * transaction that fails is dropped and its rows fall back to base; one the
 * server confirmed is dropped once base has its effect.
 */

import type { Change, ModelName, Row, RowOf } from "./types"

export type { Change, Row }

/** `Change` as the pool handles it: any model, any row. */
type AnyChange =
  | { model: string; id: string; op: "set"; row: Row }
  | { model: string; id: string; op: "patch"; patch: Record<string, unknown> }
  | { model: string; id: string; op: "delete" }

/** A server-side change, as `sync_actions` stores it. */
export type SyncAction = {
  id: number
  model: string
  model_id: string
  action: "I" | "U" | "D"
  data: Row | null
}

/** The rows of one value of an index, and their array once it was read. */
type Bucket = { rows: Map<string, Row>; list?: Row[] }

const NONE: Row[] = []

function addTo(index: Map<unknown, Bucket>, value: unknown, row: Row) {
  const bucket = index.get(value)
  if (!bucket) return void index.set(value, { rows: new Map([[row.id, row]]) })
  bucket.rows.set(row.id, row)
  bucket.list = undefined
}

function removeFrom(index: Map<unknown, Bucket>, value: unknown, id: string) {
  const bucket = index.get(value)
  if (!bucket?.rows.delete(id)) return
  bucket.list = undefined
  if (!bucket.rows.size) index.delete(value)
}

export class Pool {
  private base = new Map<string, Map<string, Row>>()
  private visible = new Map<string, Map<string, Row>>()
  private layers: { key: string; changes: AnyChange[] }[] = []
  /** Unsaved edits: model → id → the fields a draft assigned. */
  private unsaved = new Map<string, Map<string, Record<string, unknown>>>()
  private versions = new Map<string, number>()
  private arrays = new Map<string, { version: number; rows: Row[] }>()
  private listeners = new Set<() => void>()
  /** Models changed in the running `batch`; null outside of one. */
  private held: Set<string> | null = null
  /** Model → column → value → its visible rows; built by the first `by`. */
  private indexes = new Map<string, Map<string, Map<unknown, Bucket>>>()

  constructor(readonly models: readonly string[]) {
    for (const m of models) {
      this.base.set(m, new Map())
      this.visible.set(m, new Map())
      this.versions.set(m, 0)
    }
  }

  get<M extends ModelName>(model: M, id: string) {
    return this.visible.get(model)?.get(id) as RowOf<M> | undefined
  }

  /** All rows of `model`; the same array until one of them changes. */
  rows<M extends ModelName>(model: M): RowOf<M>[] {
    const version = this.version(model)
    const cached = this.arrays.get(model)
    if (cached?.version === version) return cached.rows as RowOf<M>[]
    const rows = Array.from(this.visible.get(model)!.values())
    this.arrays.set(model, { version, rows })
    return rows as RowOf<M>[]
  }

  /**
   * The rows of `model` whose `column` is `value` (a foreign key): looked
   * up, not scanned. The same array until one of them changes, so what is
   * derived from it can be cached by it.
   */
  by<M extends ModelName, C extends keyof RowOf<M> & string>(
    model: M,
    column: C,
    value: RowOf<M>[C]
  ): RowOf<M>[] {
    let columns = this.indexes.get(model)
    if (!columns) this.indexes.set(model, (columns = new Map()))
    let index = columns.get(column)
    if (!index) {
      columns.set(column, (index = new Map()))
      for (const row of this.visible.get(model)?.values() ?? [])
        addTo(index, (row as Row)[column], row)
    }
    const bucket = index.get(value)
    if (!bucket) return NONE as RowOf<M>[]
    return (bucket.list ??= Array.from(bucket.rows.values())) as RowOf<M>[]
  }

  /** Grows with every change of `model`. */
  version(model: string) {
    return this.versions.get(model) ?? 0
  }

  subscribe(listener: () => void) {
    this.listeners.add(listener)
    return () => void this.listeners.delete(listener)
  }

  /** The server rows as they are now, e.g. from a bootstrap. */
  load(rows: Record<string, Row[]>) {
    for (const m of this.models) {
      const map = new Map<string, Row>()
      for (const r of rows[m] ?? []) map.set(r.id, r)
      this.base.set(m, map)
    }
    this.recomputeAll()
  }

  /** Applies server changes to base; returns the rows to store and delete. */
  apply(actions: SyncAction[]) {
    const touched = new Map<string, Set<string>>()
    for (const a of actions) {
      const map = this.base.get(a.model)
      if (!map) continue
      if (a.action === "D" || !a.data) map.delete(a.model_id)
      else map.set(a.model_id, a.data)
      if (!touched.has(a.model)) touched.set(a.model, new Set())
      touched.get(a.model)!.add(a.model_id)
    }
    for (const [model, ids] of touched)
      for (const id of ids) this.recompute(model, id)
    this.notify(touched.keys())
    return touched
  }

  /**
   * Adds the server rows of a query and returns those that were new or
   * replaced. Rows the pool has are replaced only when the query is `newer`
   * than the pool. `gone` are ids the server no longer has.
   */
  merge(model: string, rows: Row[], newer: boolean, gone: string[]) {
    const map = this.base.get(model)
    if (!map) return []
    const added = newer ? rows : rows.filter((r) => !map.has(r.id))
    for (const r of added) map.set(r.id, r)
    for (const id of gone) map.delete(id)
    for (const { id } of added) this.recompute(model, id)
    for (const id of gone) this.recompute(model, id)
    if (added.length || gone.length) this.notify([model])
    return added
  }

  /** The confirmed rows of `model`, without pending changes. */
  baseRows(model: string): Iterable<Row> {
    return this.base.get(model)?.values() ?? []
  }

  /** The confirmed row, without pending changes. */
  baseRow(model: string, id: string) {
    return this.base.get(model)?.get(id)
  }

  /**
   * The row as saved: base with the pending transactions, without unsaved
   * edits. A draft saves the fields that differ from it.
   */
  saved(model: string, id: string) {
    let row = this.base.get(model)?.get(id)
    for (const { changes } of this.layers)
      for (const c of changes) {
        if (c.model !== model || c.id !== id) continue
        if (c.op === "set") row = c.row
        else if (c.op === "delete") row = undefined
        else if (row) row = { ...row, ...c.patch }
      }
    return row
  }

  /**
   * Sets a row's unsaved edits (a draft's assigned fields), shown on top of
   * everything; null takes them off (saved or discarded).
   */
  setUnsaved(model: string, id: string, fields: Record<string, unknown> | null) {
    let rows = this.unsaved.get(model)
    if (!rows) this.unsaved.set(model, (rows = new Map()))
    if (fields && Object.keys(fields).length) rows.set(id, fields)
    else if (!rows.delete(id)) return
    this.recompute(model, id)
    this.notify([model])
  }

  /** Lays a transaction's changes over base. */
  push(key: string, changes: Change[]) {
    this.layers.push({ key, changes: changes as AnyChange[] })
    for (const c of changes) this.recompute(c.model, c.id)
    this.notify(changes.map((c) => c.model))
  }

  /** Takes a transaction's changes off again (failed or confirmed). */
  drop(key: string) {
    const layer = this.layers.find((l) => l.key === key)
    if (!layer) return
    this.layers = this.layers.filter((l) => l !== layer)
    for (const c of layer.changes) this.recompute(c.model, c.id)
    this.notify(layer.changes.map((c) => c.model))
  }

  /**
   * Runs `change` and tells the subscribers once, at its end: every view on
   * the page is computed again each time they are told. Reads in between see
   * each change at once.
   */
  batch<T>(change: () => T): T {
    if (this.held) return change()
    const held = (this.held = new Set<string>())
    try {
      return change()
    } finally {
      this.held = null
      if (held.size) this.tell()
    }
  }

  /** Tells every subscriber to read again (e.g. once the pool is ready). */
  touch(models: Iterable<string> = this.models) {
    this.notify(models)
  }

  private recompute(model: string, id: string) {
    let row = this.saved(model, id)
    const edits = this.unsaved.get(model)?.get(id)
    if (row && edits) row = { ...row, ...edits }
    const visible = this.visible.get(model)
    if (!visible) return
    const before = visible.get(id)
    if (row) visible.set(id, row)
    else visible.delete(id)
    for (const [column, index] of this.indexes.get(model) ?? []) {
      if (before && (!row || before[column] !== row[column]))
        removeFrom(index, before[column], id)
      if (row) addTo(index, row[column], row)
    }
  }

  private recomputeAll() {
    this.indexes.clear()
    for (const m of this.models) {
      this.visible.set(m, new Map(this.base.get(m)))
      for (const { changes } of this.layers)
        for (const c of changes) if (c.model === m) this.recompute(m, c.id)
      for (const id of this.unsaved.get(m)?.keys() ?? []) this.recompute(m, id)
    }
    this.notify(this.models)
  }

  private notify(models: Iterable<string>) {
    for (const m of new Set(models)) {
      this.versions.set(m, (this.versions.get(m) ?? 0) + 1)
      this.held?.add(m)
    }
    if (!this.held) this.tell()
  }

  private tell() {
    for (const l of this.listeners) l()
  }
}
