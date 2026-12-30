import type { SQLiteDriver } from '../driver/types.js'
import type { DatabaseOptions } from '../types.js'
import { EncryptionError } from './errors.js'
import { EncryptionKeyring } from './keyring.js'

/**
 * Returns the keyring that a database opens its connections with.
 *
 * @param driver - The driver that opens the database.
 * @param options - The options of the open.
 * @returns The keyring, which is empty for a plaintext database.
 * @throws An `EncryptionError` with `INVALID_ENCRYPTION_KEY` when the option has no key function, and with
 * `ENCRYPTION_UNSUPPORTED` when the driver cannot encrypt a database.
 * @internal
 */
export function encryptionKeyringFor(driver: SQLiteDriver, options: DatabaseOptions | undefined): EncryptionKeyring {
  const encryption = options?.encryption
  if (encryption === undefined) return new EncryptionKeyring(null)
  if (typeof encryption?.key !== 'function') {
    throw new EncryptionError(
      'The encryption option needs a key function that returns 32 key bytes',
      'INVALID_ENCRYPTION_KEY',
    )
  }
  if (!driver.capabilities.encryption) {
    throw new EncryptionError(
      'The driver that this Sirannon uses cannot encrypt a database, so it cannot open one with the encryption option',
      'ENCRYPTION_UNSUPPORTED',
    )
  }
  return new EncryptionKeyring(encryption.key)
}
