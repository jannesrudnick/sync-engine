import type { SupabaseClient } from "@supabase/supabase-js"

import { DRAFT_MUTATIONS } from "./draft"
import type { EngineConfig } from "./engine"
import type { SyncAction } from "./pool"
import type { Columns, ModelName, Row } from "./types"

// PostgREST returns at most `max_rows` rows per request (Supabase: 1000).
const PAGE_SIZE = 1000

export type SupabaseSourceOptions = {
  /**
   * A Postgres function `(after bigint, max int) returns jsonb` answering
   * the delta: `{ "actions": [...] }` (compacted: the newest action of each
   * row after `after`) or `{ "reset": true }` for a client too far behind.
   * See `sync_delta` in `schema.sql`. Without it the delta reads
   * `sync_actions` directly, every action.
   */
  deltaFunction?: string
  /**
   * The private broadcast channels a database trigger pokes (see
   * `poke_sync_clients` in `schema.sql`). Without it every client listens
   * to all inserts into `sync_actions`, and the database checks each of them
   * against RLS for each client: fine for a few users, not for many.
   */
  topics?: readonly string[]
}

/** How often to look for changes by hand while realtime is not connected. */
const FALLBACK_POLL_MS = 30_000

/**
 * Models, bootstrap, delta, realtime and queries for a Supabase project
 * with the `sync_actions` table of `schema.sql`. `columns` lists per table
 * the columns its trigger records; RLS decides which rows the user gets.
 */
export function supabaseSource(
  // Any typed client: the engine reads tables by name.
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  sb: SupabaseClient<any, any, any>,
  columns: Columns,
  options: SupabaseSourceOptions = {}
): Pick<
  EngineConfig,
  "models" | "signatures" | "bootstrap" | "delta" | "subscribe" | "query"
> {
  const cols = columns as Record<string, readonly string[]>

  /** Every row of `model` in `source` (its table by default) matching `params`. */
  async function all(
    model: string,
    source = model,
    params: Record<string, unknown> = {}
  ) {
    const rows: Row[] = []
    for (;;) {
      let q = sb.from(source).select(cols[model].join(","))
      for (const [column, value] of Object.entries(params))
        q = value === null ? q.is(column, null) : q.eq(column, value)
      // After the last id, not by offset: an offset reads all it skips.
      const last = rows.at(-1)
      if (last) q = q.gt("id", last.id)
      const { data, error } = await q.order("id").limit(PAGE_SIZE)
      if (error) throw error
      rows.push(...((data ?? []) as unknown as Row[]))
      if ((data?.length ?? 0) < PAGE_SIZE) return rows
    }
  }

  return {
    models: Object.keys(columns) as ModelName[],

    signatures: Object.fromEntries(
      Object.entries(cols).map(([m, list]) => [m, [...list].sort().join()])
    ),

    async bootstrap(models) {
      // The sync id first: changes made while the rows load come again as
      // sync actions, and applying them twice is harmless.
      const syncId = await newestSyncId(sb)
      const rows: Record<string, Row[]> = {}
      await Promise.all(models.map(async (t) => (rows[t] = await all(t))))
      return { lastSyncId: syncId, rows }
    },

    async query(model, source, params) {
      // As for the bootstrap: the sync id first.
      const syncId = await newestSyncId(sb)
      return { syncId, rows: await all(model, source, params) }
    },

    async delta(syncId, limit) {
      if (options.deltaFunction) {
        const { data, error } = await sb.rpc(options.deltaFunction, {
          after: syncId,
          max: limit,
        })
        if (error) throw error
        const answer = data as { reset?: boolean; actions?: SyncAction[] }
        return answer.reset ? { reset: true } : (answer.actions ?? [])
      }
      const { data, error } = await sb
        .from("sync_actions")
        .select("id, model, model_id, action, data")
        .gt("id", syncId)
        .order("id")
        .limit(limit)
      if (error) throw error
      return data as SyncAction[]
    },

    subscribe(poke) {
      if (options.topics) return subscribeTopics(sb, options.topics, poke)
      const channel = sb
        .channel("sync")
        .on(
          "postgres_changes",
          { event: "INSERT", schema: "public", table: "sync_actions" },
          poke
        )
        // Realtime does not replay what happened while it was disconnected.
        .subscribe((status) => status === "SUBSCRIBED" && poke())
      return () => void sb.removeChannel(channel)
    },
  }
}

function subscribeTopics(
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  sb: SupabaseClient<any, any, any>,
  topics: readonly string[],
  poke: () => void
) {
  const joined = new Set<string>()
  const channels = topics.map((topic) =>
    sb
      .channel(topic, { config: { private: true } })
      .on("broadcast", { event: "poke" }, poke)
  )
  // Private channels are joined with the user's token.
  void sb.realtime.setAuth().then(() =>
    channels.forEach((channel, i) =>
      channel.subscribe((status) => {
        if (status !== "SUBSCRIBED") return void joined.delete(topics[i])
        joined.add(topics[i])
        // Realtime does not replay what happened while it was disconnected.
        poke()
      })
    )
  )
  const fallback = setInterval(() => {
    if (joined.size < topics.length && !document.hidden) poke()
  }, FALLBACK_POLL_MS)
  return () => {
    clearInterval(fallback)
    for (const channel of channels) void sb.removeChannel(channel)
  }
}

/**
 * The newest sync id the user can see, for the server's answer to a batch
 * of transactions (see `EngineConfig.send`).
 */
export async function lastSyncId(
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  sb: SupabaseClient<any, any, any>
) {
  return newestSyncId(sb).catch(() => 0)
}

async function newestSyncId(
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  sb: SupabaseClient<any, any, any>
) {
  const { data, error } = await sb
    .from("sync_actions")
    .select("id")
    .order("id", { ascending: false })
    .limit(1)
    .maybeSingle()
  if (error) throw error
  return (data as { id: number } | null)?.id ?? 0
}

/**
 * Runs a mutation a draft sent (`DRAFT_MUTATIONS`) on the server; null for
 * any other mutation, which the app runs itself. For the batch of
 * `EngineConfig.send`:
 *
 *   for (const m of batch)
 *     results.push((await runDraftMutation(sb, m, { columns, userId })) ?? (await runOwn(m)))
 *
 * Only the models in `columns` and their listed columns can be written
 * (never `id` or `user_id`); RLS still decides which rows. Running a
 * mutation twice is harmless: a create of an existing id does nothing.
 */
export async function runDraftMutation(
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  sb: SupabaseClient<any, any, any>,
  { name, args }: { name: string; args: unknown[] },
  options: {
    /** Per model the columns a draft may write, e.g. the `COLUMNS` of `supabaseSource`. */
    columns: Columns
    /** Set as `user_id` of created rows. */
    userId: string
    /** Models whose delete sets `deleted_at` instead of deleting the row. */
    softDelete?: readonly string[]
  }
): Promise<{ error?: string } | null> {
  const kinds: string[] = Object.values(DRAFT_MUTATIONS)
  if (!kinds.includes(name)) return null
  const [model, id, fields] = args as [string, string, Record<string, unknown>?]
  const allowed = (options.columns as Record<string, readonly string[]>)[model]
  if (!allowed) return { error: `Unknown model "${model}".` }
  if (typeof id !== "string") return { error: "Missing id." }

  let values: Record<string, unknown> = {}
  if (name !== DRAFT_MUTATIONS.delete) {
    for (const [k, v] of Object.entries(fields ?? {})) {
      if (k === "id" || k === "user_id" || !allowed.includes(k))
        return { error: `The column "${k}" of ${model} cannot be written.` }
      values[k] = v
    }
  }

  let result
  if (name === DRAFT_MUTATIONS.create) {
    values = { ...values, id, user_id: options.userId }
    result = await sb
      .from(model)
      .upsert(values, { onConflict: "id", ignoreDuplicates: true })
  } else if (name === DRAFT_MUTATIONS.update) {
    result = await sb.from(model).update(values).eq("id", id).select("id")
    if (!result.error && !result.data?.length)
      return { error: `The ${model} row ${id} does not exist.` }
  } else if (options.softDelete?.includes(model)) {
    result = await sb
      .from(model)
      .update({ deleted_at: new Date().toISOString() })
      .eq("id", id)
  } else {
    result = await sb.from(model).delete().eq("id", id)
  }
  return result.error ? { error: result.error.message } : {}
}
