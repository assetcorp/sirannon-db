import type { ReplicationEngine } from '../engine/engine.js'
import type { PageGroup } from './group.js'

export const pageGroups = new WeakMap<ReplicationEngine, PageGroup>()
