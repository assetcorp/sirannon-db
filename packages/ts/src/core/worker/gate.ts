import { WriteOverloadError } from '../errors.js'

/**
 * The checks that a database in object storage mode makes before and after each write.
 *
 * @internal
 */
export interface WriteAdmission {
  /** Throws when the database cannot take another write. */
  admitWrite(): void
  /** Resolves once the write is as durable as the storage options ask. */
  confirmWrite(): Promise<void>
}

async function confirmed<T>(admission: WriteAdmission, op: () => Promise<T>): Promise<T> {
  admission.admitWrite()
  const result = await op()
  await admission.confirmWrite()
  return result
}

export class WriteGate {
  private inFlight = 0

  constructor(
    private readonly limit: number,
    private readonly retryAfterMs: number,
    private readonly admission: () => WriteAdmission | null = noAdmission,
  ) {}

  run<T>(op: () => Promise<T>): Promise<T> {
    if (this.limit > 0 && this.inFlight >= this.limit) {
      return Promise.reject(new WriteOverloadError(this.limit, this.retryAfterMs))
    }
    this.inFlight++
    return this.confirm(op).finally(() => {
      this.inFlight--
    })
  }

  /**
   * Makes the storage checks of a write without counting it towards the limit on writes in flight.
   *
   * @param op - The write.
   * @returns What `op` returns.
   */
  confirm<T>(op: () => Promise<T>): Promise<T> {
    const admission = this.admission()
    return admission === null ? op() : confirmed(admission, op)
  }
}

function noAdmission(): null {
  return null
}
