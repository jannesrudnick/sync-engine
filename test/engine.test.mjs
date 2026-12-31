// Runs the engine against fake-indexeddb: `npm test`.
import "fake-indexeddb/auto"
import assert from "node:assert/strict"
import { test } from "node:test"
import { setTimeout as sleep } from "node:timers/promises"

globalThis.window = new EventTarget()
globalThis.document = Object.assign(new EventTarget(), {
  visibilityState: "visible",
})
Object.defineProperty(globalThis, "navigator", {
  value: { onLine: true },
  configurable: true,
})
console.error = () => {}
const { SyncEngine } = await import("../src/index.ts")

let db = 0
const id = (n) => `id-${n}`

/** A server with `rows` per model and its log of sync actions. */
function server(rows) {
  const calls = { bootstrap: [], sent: [], queries: 0 }
  const log = []
  const s = {
    calls,
    log,
    rows,
    down: false,
    reject: null,
    changed: undefined,
    poke: () => {},
    syncId: () => log.at(-1)?.id ?? 0,
    write(model, row, data = row) {
      rows[model] = [...(rows[model] ?? []).filter((r) => r.id !== row.id), row]
      log.push({ id: s.syncId() + 1, model, model_id: row.id, action: "U", data })
    },
  }
  return s
}

function start(s, name, config = {}) {
  const check = () => {
    if (s.down) throw new TypeError("Failed to fetch")
  }
  return new SyncEngine({
    name,
    schemaVersion: 1,
    models: ["people", "jobs"],
    async bootstrap(models) {
      check()
      s.calls.bootstrap.push([...models])
      return {
        lastSyncId: s.syncId(),
        rows: Object.fromEntries(models.map((m) => [m, s.rows[m] ?? []])),
      }
    },
    async query(model, _source, params) {
      s.calls.queries++
      const all = s.rows[model] ?? []
      return {
        syncId: s.syncId(),
        rows: all.filter((r) =>
          Object.entries(params).every(([k, v]) => r[k] === v)
        ),
      }
    },
    async delta(after) {
      check()
      const actions = s.log.filter((a) => a.id > after)
      return s.changed
        ? { actions: [], syncId: s.syncId(), changed: s.changed }
        : actions
    },
    subscribe: (poke) => ((s.poke = poke), () => {}),
    async send(batch) {
      check()
      s.calls.sent.push(...batch)
      return batch.map(() =>
        s.reject ? { error: s.reject, syncId: 0 } : { syncId: s.syncId() }
      )
    },
    onError() {},
    ...config,
  })
}

const settle = () => sleep(120)
const newDb = () => `test-${++db}:cache`

test("other columns load only their model again, and keep unsent edits", async () => {
  const name = newDb()
  const s = server({ people: [{ id: id(1), name: "a" }], jobs: [{ id: id(2) }] })
  const a = start(s, name, { signatures: { people: "name", jobs: "x" } })
  await a.ready
  await settle()
  s.down = true
  const draft = a.draft("people", id(1))
  draft.name = "edited"
  void draft.save()
  await settle()
  a.stop()

  s.down = false
  s.calls.bootstrap.length = 0
  // Written before the new column was recorded: it must not undo the load.
  s.write("people", { id: id(1), name: "b", city: "Bonn" }, { id: id(1), name: "b" })
  s.write("jobs", { id: id(2), title: "new" })
  const b = start(s, name, { signatures: { people: "name,city", jobs: "x" } })
  await b.ready
  await settle()
  assert.deepEqual(s.calls.bootstrap, [["people"]])
  assert.equal(b.pool.get("people", id(1)).city, "Bonn")
  assert.equal(b.pool.get("jobs", id(2)).title, "new")
  assert.deepEqual(s.calls.sent[0].args, ["people", id(1), { name: "edited" }])
  b.stop()

  s.calls.bootstrap.length = 0
  const c = start(s, name, { signatures: { people: "name,city", jobs: "x" } })
  await c.ready
  await settle()
  assert.deepEqual(s.calls.bootstrap, [])
  assert.equal(c.pool.get("people", id(1)).city, "Bonn")
  c.stop()
})

test("a cache of 0.5 is loaded again once, its unsent edits are sent", async () => {
  const name = newDb()
  await new Promise((resolve) => {
    const req = indexedDB.open(name, 31)
    req.onupgradeneeded = () => {
      for (const m of ["people", "jobs", "_meta", "_transactions"])
        req.result.createObjectStore(m, { keyPath: "id" })
      const t = req.transaction
      t.objectStore("_meta").put({ id: "meta", lastSyncId: 0 })
      t.objectStore("people").put({ id: "stale" })
      t.objectStore("_transactions").put({
        id: "t",
        tab: "gone",
        name: "sync.update",
        args: ["people", id(1), { name: "offline" }],
        changes: [
          { model: "people", id: id(1), op: "patch", patch: { name: "offline" } },
        ],
      })
    }
    req.onsuccess = () => (req.result.close(), resolve())
  })
  const s = server({ people: [{ id: id(1), name: "a" }] })
  const e = start(s, name)
  await e.ready
  assert.equal(e.pool.get("people", "stale"), undefined)
  await settle()
  assert.deepEqual(s.calls.sent[0].args, ["people", id(1), { name: "offline" }])
  e.stop()
})

test("new and dropped models change the stores, the rest stays", async () => {
  const name = newDb()
  const s = server({ people: [{ id: id(1) }], jobs: [{ id: id(2) }], notes: [{ id: id(3) }] })
  const models = [["people", "jobs"], ["people", "notes"], ["people", "jobs"]]
  const loaded = []
  for (const m of models) {
    s.calls.bootstrap.length = 0
    const e = start(s, name, { models: m })
    await e.ready
    await settle()
    loaded.push(s.calls.bootstrap.flat())
    assert.equal(e.pool.rows(m[1]).length, 1)
    e.stop()
  }
  assert.deepEqual(loaded, [["people", "jobs"], ["notes"], ["jobs"]])
})

test("lazy rows come only with a query and follow it", async () => {
  const s = server({ jobs: [{ id: id(1), person: "p" }, { id: id(2), person: "q" }] })
  const e = start(s, newDb(), { lazy: ["jobs"] })
  await e.ready
  s.write("jobs", { id: id(3), person: "q" })
  s.poke()
  await settle()
  assert.equal(e.pool.rows("jobs").length, 0)

  const stop = e.watchQuery({
    model: "jobs",
    source: "jobs",
    params: { person: "p" },
    filter: (r) => r.person === "p",
  })
  await settle()
  assert.deepEqual(e.pool.rows("jobs").map((r) => r.id), [id(1)])
  s.write("jobs", { id: id(4), person: "p" })
  s.poke()
  await settle()
  assert.equal(e.pool.rows("jobs").length, 2)

  // The server only says that the model changed: one row gone, one renamed.
  s.changed = ["jobs"]
  s.rows.jobs = [{ id: id(1), person: "p", title: "new" }]
  s.log.push({ id: s.syncId() + 1, model: "jobs" })
  s.poke()
  await sleep(1300)
  assert.deepEqual(e.pool.rows("jobs"), s.rows.jobs)
  stop()
  e.stop()
})

test("a query refreshes a row the server leaves out of bootstrap and delta", async () => {
  const s = server({ people: [{ id: id(1), name: "in" }] })
  const e = start(s, newDb())
  await e.ready
  const spec = { model: "people", source: "people", params: { id: id(2) } }
  s.rows.people = [...s.rows.people, { id: id(2), name: "old" }]
  await e.loadQuery(spec)
  assert.equal(e.pool.get("people", id(2)).name, "old")

  // Changed on the server, and nothing told the client.
  s.rows.people = [{ id: id(1), name: "in" }, { id: id(2), name: "new" }]
  await e.loadQuery(spec)
  assert.equal(e.pool.get("people", id(2)).name, "new")
  s.rows.people = [{ id: id(1), name: "in" }]
  await e.loadQuery(spec)
  assert.deepEqual(e.pool.rows("people").map((r) => r.id), [id(1)])
  e.stop()
})

test("an index follows edits, rollbacks and server changes", async () => {
  const s = server({ people: [{ id: id(1), team: "a" }, { id: id(2), team: "a" }] })
  const e = start(s, newDb())
  await e.ready
  const ids = (team) => e.pool.by("people", "team", team).map((r) => r.id)
  assert.deepEqual(ids("a"), [id(1), id(2)])
  assert.equal(e.pool.by("people", "team", "a"), e.pool.by("people", "team", "a"))
  const draft = e.draft("people", id(1))
  draft.team = "b"
  assert.deepEqual([ids("a"), ids("b")], [[id(2)], [id(1)]])
  s.reject = "no"
  assert.equal(await draft.save(), "no")
  assert.deepEqual([ids("b"), ids("a").sort()], [[], [id(1), id(2)]])
  s.write("people", { id: id(2), team: "c" })
  s.poke()
  await settle()
  assert.deepEqual([ids("a"), ids("c")], [[id(1)], [id(2)]])
  e.stop()
})

test("undo skips what the app saved by itself and what failed", async () => {
  const s = server({ people: [{ id: id(1), name: "a", seen: null }] })
  const e = start(s, newDb())
  await e.ready
  const draft = e.draft("people", id(1))
  draft.seen = "now"
  await draft.save({ undo: false })
  assert.equal(e.canUndo, false)
  s.reject = "no"
  draft.name = "b"
  await draft.save()
  assert.equal(e.canUndo, false)
  s.reject = null
  draft.name = "c"
  await draft.save()
  await e.undo()
  assert.equal(e.pool.get("people", id(1)).name, "a")
  assert.equal(e.canRedo, true)
  e.stop()
})

test("the status says when the server can't be reached, and recovers", async () => {
  const s = server({ people: [] })
  s.down = true
  const e = start(s, newDb())
  assert.equal(e.status, "loading")
  await sleep(1300)
  assert.equal(e.status, "offline")
  s.down = false
  await e.ready
  assert.equal(e.status, "ready")
  e.stop()
})

test("a save tells the page once, and once more when it is confirmed", async () => {
  const s = server({ people: [{ id: id(1), name: "a" }, { id: id(2), name: "a" }] })
  const e = start(s, newDb())
  await e.ready
  await settle()
  const drafts = [1, 2].map((n) => e.draft("people", id(n)))
  for (const d of drafts) d.name = "b"
  let told = 0
  e.pool.subscribe(() => told++)
  const saved = drafts[0].save()
  assert.equal(told, 1)
  assert.equal(e.pool.get("people", id(1)).name, "b")
  await Promise.all([saved, drafts[1].save()])
  while (e.pending) await sleep(5)
  assert.ok(told <= 4, `told ${told} times`)
  e.stop()
})
