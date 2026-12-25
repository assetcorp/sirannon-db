import type { CapabilitiesResponse } from '../server/capabilities.js'
import { REQUIRED_DEVICE_SYNC_CAPABILITIES } from '../server/capabilities.js'
import { getJson, type RequestIdentity } from './http-json.js'
import { RemoteError } from './types.js'

export interface CapabilityCheckOptions extends RequestIdentity {
  url: string
  requestTimeoutMs?: number
  cancel?: AbortSignal
}

/** The capability tokens that a server announces, with the digest of the operation registry that it serves. */
export interface CapabilityReport {
  capabilities: string[]
  registryDigest: string | undefined
}

function validateCapabilities(raw: unknown): CapabilityReport {
  const record = raw as Partial<CapabilitiesResponse> | null
  if (
    record === null ||
    typeof record !== 'object' ||
    !Array.isArray(record.capabilities) ||
    record.capabilities.some(name => typeof name !== 'string')
  ) {
    throw new RemoteError('INVALID_RESPONSE', 'Capabilities response is malformed')
  }
  const digest = record.registry?.digest
  if (digest !== undefined && typeof digest !== 'string') {
    throw new RemoteError('INVALID_RESPONSE', 'Capabilities response carries a non-string registry digest')
  }
  return { capabilities: record.capabilities, registryDigest: digest }
}

export async function fetchCapabilityReport(options: CapabilityCheckOptions): Promise<CapabilityReport> {
  return validateCapabilities(
    await getJson(`${options.url}/capabilities`, options, options.requestTimeoutMs, options.cancel),
  )
}

export async function fetchServerCapabilities(options: CapabilityCheckOptions): Promise<string[]> {
  return (await fetchCapabilityReport(options)).capabilities
}

export async function verifyDeviceSyncCapabilities(options: CapabilityCheckOptions): Promise<string[]> {
  let capabilities: string[]
  try {
    capabilities = await fetchServerCapabilities(options)
  } catch (err) {
    if (err instanceof RemoteError && err.code === 'NOT_FOUND') {
      throw new RemoteError(
        'SYNC_UNSUPPORTED',
        'The server does not announce capabilities; it predates device sync and cannot sync safely. Upgrade the server.',
      )
    }
    throw err
  }

  const announced = new Set(capabilities)
  const missing = REQUIRED_DEVICE_SYNC_CAPABILITIES.filter(name => !announced.has(name))
  if (missing.length === REQUIRED_DEVICE_SYNC_CAPABILITIES.length) {
    throw new RemoteError(
      'DEVICE_SYNC_NOT_ACCEPTED',
      'The server keeps device sync off; the server has to set acceptDeviceSync before a device can sync.',
    )
  }
  if (missing.length > 0) {
    throw new RemoteError(
      'SYNC_UNSUPPORTED',
      `The server does not support required device sync capabilities: ${missing.join(', ')}. Upgrade the server.`,
    )
  }
  return capabilities
}
