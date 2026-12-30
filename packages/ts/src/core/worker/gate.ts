import { WriteOverloadError } from '../errors.js'

/**
 * The checks that a database in object storage mode makes before and after each write.
 *
 * @internal
 */
export interface WriteAdmission {
  /** Throws when the database cannot take another write. */
  admitWrite(): void
  /**
   * Resolves once the write is as durable as the storage options ask.
   *
   * @param onPrimary - Whether only the primary of a replication group can confirm the write. A replica otherwise
   * confirms every write at once.
   */
  confirmWrite(onPrimary?: boolean): Promise<void>
}

async function admitted<T>(admission: WriteAdmission, op: () => Promise<T>): Promise<T> {
  admission.admitWrite()
  return op()
}

async function confirmed<T>(admission: WriteAdmission, op: () => Promise<T>): Promise<T> {
  const result = await admitted(admission, op)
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
    return this.count(() => this.confirm(op))
  }

  /**
   * Admits a write of a replication engine. The engine waits for the object store after it meets the write concern.
   *
   * @param op - The write.
   * @returns What `op` returns.
   */
  runReplicated<T>(op: () => Promise<T>): Promise<T> {
    const admission = this.admission()
    return this.count(admission === null ? op : () => admitted(admission, op))
  }

  private count<T>(op: () => Promise<T>): Promise<T> {
    if (this.limit > 0 && this.inFlight >= this.limit) {
      return Promise.reject(new WriteOverloadError(this.limit, this.retryAfterMs))
    }
    this.inFlight++
    return op().finally(() => {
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
