import { type GateEnvironment, GROUP_ID, serverBaseUrlFor } from './gate-environment.js'

export interface BackupStatus {
  running: boolean
  lastRun?: { destinationName: string; finishedAt: number }
  lastSkip?: { reason: string; preferredNodeId?: string }
  lastError?: { code: string; message: string }
}

export async function backupStatusOf(env: GateEnvironment, nodeId: string): Promise<BackupStatus> {
  const response = await fetch(`${serverBaseUrlFor(env, nodeId)}/db/${GROUP_ID}/backup`, {
    signal: AbortSignal.timeout(5_000),
  })
  if (!response.ok) throw new Error(`Backup status on ${nodeId} returned ${response.status}: ${await response.text()}`)
  return (await response.json()) as BackupStatus
}

export async function triggerBackup(env: GateEnvironment, nodeId: string): Promise<void> {
  const response = await fetch(`${serverBaseUrlFor(env, nodeId)}/db/${GROUP_ID}/backup`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: '{}',
    signal: AbortSignal.timeout(10_000),
  })
  if (response.status !== 202) {
    throw new Error(`Backup trigger on ${nodeId} returned ${response.status}: ${await response.text()}`)
  }
}
