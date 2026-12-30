import * as v from 'valibot'
import { CoordinatorError } from '../errors.js'
import { cloneCompatibility, cloneMetadata, FIRST_FEATURE_LEVEL } from './group-rules.js'
import type {
  CoordinatorCompatibilityMetadata,
  CoordinatorLease,
  CoordinatorNodeSession,
  CoordinatorPrimary,
  ReplicationGroupState,
} from './types.js'

export type LeaseKind = 'controller' | 'node-session'

export interface SerializedLease {
  id: string
  kind: LeaseKind
  clusterId: string
  holderId: string
  ttlMs: number
  grantedAtMs: number
  expiresAtMs: number
  metadata?: Record<string, unknown>
}

export interface SerializedNodeSession {
  clusterId: string
  nodeId: string
  lease: SerializedLease
  endpoint?: string
  replicationEndpoint?: string
  groupIds: string[]
  dataBearing: boolean
  voting: boolean
  compatibility?: CoordinatorCompatibilityMetadata
  featureLevel?: number
  metadata?: Record<string, unknown>
}

export interface SerializedReplicationGroupState {
  clusterId: string
  groupId: string
  votingDataBearingNodeIds: string[]
  currentPrimary: CoordinatorPrimary | null
  primaryTerm: string
  durabilityPointSeq?: string
  commitVersionFloor?: string
  inSyncNodeIds: string[]
  drainingNodeIds: string[]
  repairingNodeIds: string[]
  faultedNodeIds: string[]
  pendingVoterNodeIds?: string[]
  compatibility?: CoordinatorCompatibilityMetadata
  featureLevel?: number
  inSyncMajorityTerm?: string
  historyTails?: Record<string, { sessionLeaseId: string; primaryTerm: string; hlc?: string; txId?: string }>
  updatedAtMs: number
}

export function serializeLease(lease: SerializedLease): string {
  return JSON.stringify(lease)
}

export function parseLease(raw: string): CoordinatorLease {
  const value = JSON.parse(raw) as SerializedLease
  return {
    ...value,
    metadata: cloneMetadata(value.metadata),
  }
}

export function parseNodeSession(raw: string): CoordinatorNodeSession {
  const value = JSON.parse(raw) as SerializedNodeSession
  return {
    ...value,
    lease: parseLease(JSON.stringify(value.lease)),
    groupIds: [...value.groupIds],
    compatibility: cloneCompatibility(value.compatibility),
    metadata: cloneMetadata(value.metadata),
  }
}

export function parseLeaseIdForEntry(kind: LeaseKind, raw: string): string | null {
  try {
    if (kind === 'node-session') {
      return parseNodeSession(raw).lease.id
    }
    return parseLease(raw).id
  } catch {
    return null
  }
}

/**
 * Holds where etcd stored a group record: the revision of the write and the ID of the etcd cluster.
 *
 * @internal
 */
export interface GroupStateStamp {
  /** Holds the etcd revision at which etcd stored the record. */
  version: bigint
  /** Holds the ID of the etcd cluster that stored the record. */
  storeId: string
}

export function serializeGroupState(state: ReplicationGroupState): string {
  const { pendingVoterNodeIds, featureLevel, inSyncMajorityTerm, historyTails, version, storeId, ...fields } = state
  const { commitVersionFloor, ...rest } = fields
  const tails = Object.entries(historyTails ?? {})
  const serialized: SerializedReplicationGroupState = {
    ...rest,
    currentPrimary: state.currentPrimary ? { ...state.currentPrimary } : null,
    votingDataBearingNodeIds: [...state.votingDataBearingNodeIds],
    primaryTerm: state.primaryTerm.toString(),
    durabilityPointSeq: state.durabilityPointSeq.toString(),
    ...(commitVersionFloor === undefined ? {} : { commitVersionFloor: commitVersionFloor.toString() }),
    inSyncNodeIds: [...state.inSyncNodeIds],
    drainingNodeIds: [...state.drainingNodeIds],
    repairingNodeIds: [...state.repairingNodeIds],
    faultedNodeIds: [...state.faultedNodeIds],
    ...(pendingVoterNodeIds.length > 0 ? { pendingVoterNodeIds: [...pendingVoterNodeIds] } : {}),
    compatibility: cloneCompatibility(state.compatibility),
    ...(featureLevel > FIRST_FEATURE_LEVEL ? { featureLevel } : {}),
    ...(inSyncMajorityTerm > 0n ? { inSyncMajorityTerm: inSyncMajorityTerm.toString() } : {}),
    ...(tails.length > 0
      ? {
          historyTails: Object.fromEntries(
            tails.map(([id, tail]) => [id, { ...tail, primaryTerm: tail.primaryTerm.toString() }]),
          ),
        }
      : {}),
  }
  return JSON.stringify(serialized)
}

const NODE_IDS_SCHEMA = v.array(v.string())
const SEQUENCE_SCHEMA = v.pipe(v.string(), v.regex(/^\d+$/))
const PAGE_ID = v.pipe(v.string(), v.regex(/^[0-9a-f]{32}$/))

const SERIALIZED_GROUP_STATE_SCHEMA = v.object({
  clusterId: v.string(),
  groupId: v.string(),
  votingDataBearingNodeIds: NODE_IDS_SCHEMA,
  currentPrimary: v.nullable(v.object({ nodeId: v.string(), endpoint: v.optional(v.string()) })),
  primaryTerm: SEQUENCE_SCHEMA,
  durabilityPointSeq: v.optional(SEQUENCE_SCHEMA),
  durabilityCommitId: v.optional(PAGE_ID),
  pageSnapshotId: v.optional(PAGE_ID),
  commitVersionFloor: v.optional(SEQUENCE_SCHEMA),
  pageUpgrade: v.optional(
    v.object({
      id: PAGE_ID,
      term: SEQUENCE_SCHEMA,
      primary: v.string(),
      leases: v.record(v.string(), v.string()),
      inSync: NODE_IDS_SCHEMA,
      voters: NODE_IDS_SCHEMA,
      saved: NODE_IDS_SCHEMA,
      sequence: v.optional(SEQUENCE_SCHEMA),
    }),
  ),
  inSyncNodeIds: NODE_IDS_SCHEMA,
  inSyncSessionLeases: v.optional(v.record(v.string(), v.string())),
  retiredToClusterId: v.optional(v.pipe(v.string(), v.minLength(1))),
  drainingNodeIds: NODE_IDS_SCHEMA,
  repairingNodeIds: NODE_IDS_SCHEMA,
  faultedNodeIds: v.optional(NODE_IDS_SCHEMA),
  pendingVoterNodeIds: v.optional(NODE_IDS_SCHEMA),
  compatibility: v.optional(
    v.object({
      packageVersion: v.optional(v.string()),
      specVersion: v.optional(v.string()),
      protocolVersion: v.optional(v.string()),
    }),
  ),
  featureLevel: v.optional(v.pipe(v.number(), v.safeInteger(), v.minValue(FIRST_FEATURE_LEVEL))),
  inSyncMajorityTerm: v.optional(SEQUENCE_SCHEMA),
  historyTails: v.optional(
    v.record(
      v.string(),
      v.object({
        sessionLeaseId: v.string(),
        primaryTerm: SEQUENCE_SCHEMA,
        hlc: v.optional(v.string()),
        txId: v.optional(v.string()),
        pagePosition: v.optional(
          v.pipe(
            v.object({
              commitId: PAGE_ID,
              sequence: SEQUENCE_SCHEMA,
              commitVersion: v.optional(SEQUENCE_SCHEMA),
              commitStoreId: v.optional(v.pipe(v.string(), v.minLength(1))),
            }),
            v.check(
              ({ commitVersion, commitStoreId }) => (commitVersion === undefined) === (commitStoreId === undefined),
              'A recorded version requires the ID of the store that assigns it',
            ),
          ),
        ),
      }),
    ),
  ),
  updatedAtMs: v.number(),
})

/**
 * Reads a replication-group record that the etcd coordinator stored, in this release's format or an earlier one's.
 *
 * @param raw - The JSON text that etcd holds for the group.
 * @param stamp - The etcd revision at which etcd stored that text and the ID of the etcd cluster that stored it, which
 * become the state's `version` and `storeId`.
 * @returns The group state, with no pending voters, no faulted nodes, a durability point of 0, feature level 1, and
 * an in-sync majority term of 0 where the record omits them.
 * @throws CoordinatorError when the text is not a group record that this release can read.
 *
 * @internal
 */
export function parseGroupState(raw: string, stamp: GroupStateStamp): ReplicationGroupState {
  let parsed: unknown
  try {
    parsed = JSON.parse(raw)
  } catch (err: unknown) {
    throw new CoordinatorError('etcd holds a replication-group record that is not JSON', {
      cause: err instanceof Error ? err.message : String(err),
    })
  }
  const result = v.safeParse(SERIALIZED_GROUP_STATE_SCHEMA, parsed)
  if (!result.success) {
    throw new CoordinatorError('etcd holds a replication-group record in a format that this release cannot read', {
      issues: result.issues.map(issue => `${v.getDotPath(issue) ?? '(record)'}: ${issue.message}`),
    })
  }
  const { historyTails, commitVersionFloor, ...value } = result.output
  return {
    ...value,
    ...(commitVersionFloor === undefined ? {} : { commitVersionFloor: BigInt(commitVersionFloor) }),
    ...(historyTails
      ? {
          historyTails: Object.fromEntries(
            Object.entries(historyTails).map(([id, tail]) => [id, { ...tail, primaryTerm: BigInt(tail.primaryTerm) }]),
          ),
        }
      : {}),
    currentPrimary: value.currentPrimary ? { ...value.currentPrimary } : null,
    votingDataBearingNodeIds: [...value.votingDataBearingNodeIds],
    primaryTerm: BigInt(value.primaryTerm),
    durabilityPointSeq: value.durabilityPointSeq !== undefined ? BigInt(value.durabilityPointSeq) : 0n,
    inSyncNodeIds: [...value.inSyncNodeIds],
    drainingNodeIds: [...value.drainingNodeIds],
    repairingNodeIds: [...value.repairingNodeIds],
    faultedNodeIds: [...(value.faultedNodeIds ?? [])],
    pendingVoterNodeIds: [...(value.pendingVoterNodeIds ?? [])],
    compatibility: cloneCompatibility(value.compatibility),
    featureLevel: value.featureLevel ?? FIRST_FEATURE_LEVEL,
    inSyncMajorityTerm: value.inSyncMajorityTerm !== undefined ? BigInt(value.inSyncMajorityTerm) : 0n,
    version: stamp.version,
    storeId: stamp.storeId,
  }
}
