import { assertSqlAllowed } from '../../core/sql-guard.js'
import { withoutLeadingComments } from '../../core/sql-statement-start.js'
import { checkSchemaChange, type SchemaChange } from '../../core/sync/schema-change.js'
import { replicatesSchemaObjects } from '../coordinator/feature-level-rules.js'
import { REPLICATED_SCHEMA_OBJECTS_FEATURE_LEVEL } from '../coordinator/group-rules.js'
import { ReplicationError } from '../errors.js'
import type { ReplicationEngine } from './engine.js'

const SCHEMA_STATEMENT_RE = /^(?:CREATE|ALTER|DROP)\b/i

const SCHEMA_STATEMENT_PREVIEW_LENGTH = 120

const SCHEMA_OBJECT_KINDS: ReadonlySet<SchemaChange['kind']> = new Set([
  'create-trigger',
  'drop-trigger',
  'create-view',
  'drop-view',
  'rename-table',
  'rename-column',
  'drop-column',
])

/**
 * Holds a schema change that the primary runs and replicates: the statement that replicas replay, and what it changes.
 *
 * @internal
 */
export interface ReplicatedSchemaChange {
  readonly statement: string
  readonly change: SchemaChange
}

/**
 * Returns the schema change that a replica will replay for a statement, or `null` when the statement changes no schema.
 *
 * A statement that opens with `CREATE`, `ALTER`, or `DROP` changes the schema, so the function checks it against the
 * replication allowlist before the primary runs it. Every replica refuses a schema change outside that allowlist, so
 * the primary refuses it too, and the replicas keep the same schema as the primary.
 *
 * @param sql - The statement that the caller wants to run, which can open with whitespace, comments, and semicolons.
 * @returns The statement without its leading whitespace, comments, and semicolons, with what it changes, when it is a
 * schema change on the allowlist, or `null` for every statement that changes no schema.
 * @throws ForbiddenSqlError when the query API refuses the statement, such as one that names a reserved table.
 * @throws ReplicationError when the statement changes the schema in a way that replicas cannot replay, such as a
 * temporary object, `CREATE TABLE ... AS SELECT`, or a string that holds two statements.
 *
 * @internal
 */
export function replicatedSchemaChangeOf(sql: string): ReplicatedSchemaChange | null {
  const statement = withoutLeadingComments(sql)
  if (!SCHEMA_STATEMENT_RE.test(statement)) return null
  assertSqlAllowed(statement)
  const check = checkSchemaChange(statement)
  if ('refusal' in check) {
    throw new ReplicationError(
      `This node refuses the schema change, because ${check.refusal}: ${statement.slice(0, SCHEMA_STATEMENT_PREVIEW_LENGTH)}`,
    )
  }
  return { statement, change: check.change }
}

/**
 * Returns whether every node of this node's group replays triggers, views, renames, and column drops. A static-mode
 * group has no feature level, so its operator upgrades the replicas before the primary.
 *
 * @param engine - The node's engine.
 * @returns `true` in static mode, and in coordinator mode once the group's feature level reaches 3.
 *
 * @internal
 */
export function groupReplaysSchemaObjects(engine: ReplicationEngine): boolean {
  return !engine.isCoordinatorMode() || replicatesSchemaObjects(engine.coordinatorState)
}

/**
 * Refuses a trigger, view, rename, or column drop while some node of the group cannot replay it, so that no node
 * stops at a batch that it rejects.
 *
 * @param engine - The primary's engine.
 * @param change - The schema change that the caller wants to run.
 * @throws ReplicationError when the group's feature level is below 3.
 *
 * @internal
 */
export function assertGroupReplaysSchemaChange(engine: ReplicationEngine, change: SchemaChange): void {
  const table = change.kind === 'create-table' ? change.table : change.kind === 'rename-table' ? change.to : undefined
  if (engine.host && table && ['__schema__', '__migrations__', '__expiry_rules__'].includes(table.toLowerCase()))
    throw new ReplicationError(`The table '${table}' uses a reserved first-sync page name`)
  if (!SCHEMA_OBJECT_KINDS.has(change.kind) || groupReplaysSchemaObjects(engine)) return
  throw new ReplicationError(
    `This node refuses the ${change.kind.replace('-', ' ')}, because replication group members replay triggers, views, renames, and column drops only from feature level ${REPLICATED_SCHEMA_OBJECTS_FEATURE_LEVEL}; raise the group's feature level once every member supports it`,
  )
}
