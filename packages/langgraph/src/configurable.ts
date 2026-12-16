import type { RunnableConfig } from '@langchain/core/runnables'

export type ConfigurableKey = 'thread_id' | 'checkpoint_ns' | 'checkpoint_id'

export function optionalKey(config: RunnableConfig | undefined, key: ConfigurableKey): string | undefined {
  const value: unknown = config?.configurable?.[key]
  if (value === undefined || value === null) return undefined
  if (typeof value === 'string') return value
  if (typeof value === 'number' && Number.isFinite(value)) return String(value)
  throw new TypeError(`"configurable.${key}" must be a string, but the config holds a value of type ${typeof value}`)
}

export function optionalCheckpointId(config: RunnableConfig | undefined): string | undefined {
  const checkpointId = optionalKey(config, 'checkpoint_id')
  return checkpointId === '' ? undefined : checkpointId
}

export function requiredKey(config: RunnableConfig | undefined, key: ConfigurableKey, operation: string): string {
  const value = optionalKey(config, key)
  if (value === undefined || value === '') {
    throw new Error(
      `Failed to ${operation}: the config has no "configurable.${key}". Pass one, for example ` +
        `graph.invoke(input, { configurable: { thread_id: 'my-thread' } })`,
    )
  }
  return value
}

export function listLimit(limit: unknown): number | undefined {
  if (limit === undefined || limit === null) return undefined
  if (typeof limit !== 'number' || !Number.isSafeInteger(limit) || limit < 0) {
    throw new RangeError(`The list limit must be a non-negative safe integer, but it is ${String(limit)}`)
  }
  return limit
}

export function definedFilter(filter: Record<string, unknown> | undefined): [string, string][] {
  const entries: [string, string][] = []
  for (const [key, value] of Object.entries(filter ?? {})) {
    if (value === undefined) continue
    entries.push([key, JSON.stringify(value)])
  }
  return entries
}

export function matchesFilter(metadata: unknown, filter: readonly [string, string][]): boolean {
  if (filter.length === 0) return true
  if (metadata === null || typeof metadata !== 'object') return false
  const record = metadata as Record<string, unknown>
  return filter.every(([key, expected]) => Object.hasOwn(record, key) && JSON.stringify(record[key]) === expected)
}
