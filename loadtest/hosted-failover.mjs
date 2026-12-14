import { setTimeout as delay } from 'node:timers/promises'

const controller = process.argv.includes('--lose-controller')
const standby = process.argv.includes('--lose-standby')
export const failover = controller || standby
export const active = process.argv.includes('--smoke') ? 24 : 333
export const leases = failover
  ? { sessionTtlMs: 2000, controller: { leaseTtlMs: 1000, tickIntervalMs: 100 } }
  : process.argv.includes('--short-lease')
    ? { sessionTtlMs: 5000, controller: { leaseTtlMs: 5000 } }
    : { controller: true }

if (
  (controller && standby) ||
  (failover && (process.argv.includes('--drain') || process.argv.includes('--short-lease')))
)
  throw new Error('Choose a single failover scenario')

export async function startVoters(children, master) {
  const start = child => child.request({ action: 'start', master })
  if (!failover) return Promise.all(children.map(start))
  const first = children[controller ? 0 : 1]
  const reading = await start(first)
  const deadline = performance.now() + 30_000
  while ((await first.request({ action: 'status', starting: true })).controller !== 'active') {
    if (performance.now() > deadline) throw new Error('No controller acquired the lease')
    await delay(50)
  }
  return Promise.all(children.map(child => (child === first ? reading : start(child))))
}

export function status(node, pool, nodeId, starting) {
  const primaries = []
  if (failover && !starting) {
    for (let index = 0; index < active; index++) {
      const state = pool.groupState(`orders-${index}`)
      if (!state?.currentPrimary || state.inSyncNodeIds.length !== state.votingDataBearingNodeIds.length)
        throw new Error(`The voters are not in sync for orders-${index} before the crash`)
      if (state.currentPrimary.nodeId === nodeId) primaries.push(index)
    }
  }
  return { controller: node.status().controller, primaries }
}
