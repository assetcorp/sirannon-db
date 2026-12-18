export const DEFAULT_BATCH_SIZE = 100
export const DEFAULT_BATCH_INTERVAL_MS = 100
export const DEFAULT_MAX_CLOCK_DRIFT_MS = 60_000
export const DEFAULT_MAX_PENDING_BATCHES = 10
export const DEFAULT_MAX_BATCH_CHANGES = 1000
export const DEFAULT_ACK_TIMEOUT_MS = 5_000
export const DEFAULT_SYNC_BATCH_SIZE = 10_000
export const DEFAULT_MAX_CONCURRENT_SYNCS = 2
export const DEFAULT_MAX_SYNC_DURATION_MS = 1_800_000
export const DEFAULT_MAX_SYNC_LAG_BEFORE_READY = 100
export const DEFAULT_SYNC_ACK_TIMEOUT_MS = 30_000
export const DEFAULT_CATCH_UP_DEADLINE_MS = 600_000
export const DEFAULT_MAX_COMPACTION_BYTES_PER_SECOND = 64 * 1024 * 1024
export const DEFAULT_COORDINATOR_SESSION_TTL_MS = 10_000
export const COORDINATOR_SESSION_RENEWAL_FLOOR_MS = 1_000
export const DEFAULT_WRITE_CONCERN_TIMEOUT_MS = 5_000
export const DEFAULT_MAX_REPLICA_LAG_MS = 1_000
export const REPLICA_LAG_CHECK_INTERVAL_MS = 100
export const SUPPORTED_FEATURE_LEVEL = 3
export const FIRST_PRIMARY_TERM = 1n

export const COORDINATOR_ENDPOINTS_REFUSAL =
  'Coordinator mode takes every member address from the coordinator sessions, so it refuses configured endpoints; set replicationEndpoint and endpoint in the coordinator config instead'

export const SAFE_SQL_PREFIX_RE =
  /^\s*(INSERT|UPDATE|DELETE|SELECT|CREATE\s+TABLE|ALTER\s+TABLE|DROP\s+TABLE|CREATE\s+(?:UNIQUE\s+)?INDEX|DROP\s+INDEX|CREATE\s+TRIGGER|DROP\s+TRIGGER|CREATE\s+VIEW|DROP\s+VIEW)\b/i

export const IDENTIFIER_RE = /^[a-zA-Z_][a-zA-Z0-9_]*$/

export const DDL_DENY_RE = /\b(load_extension|ATTACH|randomblob|zeroblob|writefile|readfile|fts3_tokenizer)\b/i

export { extractDroppedTable, validateDdlSafety as isSyncSafeDdl } from '../../core/sync/validators.js'
