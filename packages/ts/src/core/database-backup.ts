import { type BackupCapabilities, describeBackupCapabilities } from './backup/capabilities.js'
import type { BackupChainLocation } from './backup/capture-support.js'
import { type BackupChain, type BackupChainRecord, DEFAULT_CHAIN_NAME } from './backup/chain.js'
import {
  type BackupRestorePlan,
  type BackupSafeToDeleteOptions,
  backupPiecesSafeToDelete,
  planBackupRestore,
} from './backup/chain-queries.js'
import { type CheckpointResult, checkpointLogWithoutWaiting } from './backup/checkpoint.js'
import { BackupCopyAdmission } from './backup/copy-admission.js'
import type { BackupCycle } from './backup/cycle.js'
import { type BackupCycleOptions, defaultStagingDir } from './backup/cycle-options.js'
import type { BackupCycleStatus } from './backup/cycle-status.js'
import type { BackupFileReport, BackupRunReport, BackupToDestinationOptions } from './backup/report.js'
import { startCopyWithoutHoldingWriter } from './backup/start-guard.js'
import type { BackupVerifyResult } from './backup/verify.js'
import { invokeCallerCallback } from './caller-callbacks.js'
import type { BackupEngine, DriverCapabilities, SQLiteConnection } from './driver/types.js'
import { SirannonError } from './errors.js'
import type { BackupScheduleOptions } from './types.js'

type RunExclusive = (op: () => Promise<void>) => Promise<void>

const CYCLE_TURNS_PER_CHECKPOINT = 2

interface EmptiedLogTurn {
  settled: boolean
  read: (writer: SQLiteConnection) => Promise<void>
}

export class DatabaseBackupController {
  private readonly cancellers: (() => void)[] = []
  private cycle: BackupCycle | null = null
  private cycleOptions: BackupCycleOptions | null = null
  private cycleStarted: Promise<void> = Promise.resolve()
  private readonly copies: BackupCopyAdmission
  private readonly copyWriter: SQLiteConnection
  private cycleCheckpoints = 0
  private checkpointRequests = 0
  private lastCycleCheckpoint: CheckpointResult | undefined
  private copiesInFlight = 0
  private readonly emptiedLogTurns = new Set<EmptiedLogTurn>()
  private admit: <T>(work: () => Promise<T>) => Promise<T> = work => work()
  private phase = 0

  share(limit: <T>(work: () => Promise<T>) => Promise<T>, phase: number): void {
    this.admit = limit
    this.phase = phase
    if (this.cycleOptions && !this.cycle) this.startCycle(this.cycleOptions)
  }

  defer(options: BackupCycleOptions): void {
    this.cycleOptions = options
  }

  constructor(
    private readonly runExclusive: RunExclusive,
    private readonly acquireWriter: () => SQLiteConnection,
    private readonly driverCapabilities: DriverCapabilities,
    private readonly databaseId: string,
    private readonly sourcePath: string,
    private readonly engine?: BackupEngine,
    private readonly keyId: () => string | undefined = () => undefined,
    private readonly maintenance?: (needed: () => Promise<boolean>, op: () => Promise<void>) => Promise<void>,
  ) {
    this.copies = new BackupCopyAdmission(runExclusive)
    this.copyWriter = this.copies.writer(acquireWriter)
  }

  private require(): BackupEngine {
    if (!this.engine) {
      throw new SirannonError(
        'Backups need a driver that can write files; this driver does not provide one',
        'BACKUP_UNSUPPORTED',
      )
    }
    return this.engine
  }

  private requireCycle(): BackupCycle {
    if (!this.cycle) {
      throw new SirannonError(
        `Database '${this.databaseId}' opened without the backups option, so it captures no change log and extends no chain`,
        'BACKUP_UNSUPPORTED',
      )
    }
    return this.cycle
  }

  capabilities(): BackupCapabilities {
    return describeBackupCapabilities(
      this.driverCapabilities,
      this.engine !== undefined,
      this.engine?.streamsToDestination() ?? false,
    )
  }

  /**
   * Returns `true` while a copy runs, from the call that starts it until SQLite stops writing it, so that the database
   * keeps the writer that the copy reads through open.
   */
  get copying(): boolean {
    return this.copiesInFlight > 0 || this.copies.copying
  }

  async canReleaseWriter(): Promise<boolean> {
    const cycle = this.cycle
    return !!cycle && this.lastCycleCheckpoint?.emptied === true && (await cycle.canReleaseWriter())
  }

  async backup(destPath: string): Promise<BackupFileReport> {
    const engine = this.require()
    const copy = await this.admit(() =>
      this.countCopy(
        startCopyWithoutHoldingWriter(this.copies.runAdmitted, onFirstStep =>
          engine.backup(this.copyWriter, destPath, onFirstStep),
        ),
      ),
    )
    return { ...copy, databaseId: this.databaseId, sourcePath: this.sourcePath }
  }

  backupTo(options: BackupToDestinationOptions): Promise<BackupRunReport> {
    return this.admit(() => this.copyToDestination(options))
  }

  private copyToDestination(options: BackupToDestinationOptions): Promise<BackupRunReport> {
    const engine = this.require()
    return this.countCopy(
      startCopyWithoutHoldingWriter(this.copies.runAdmitted, onFirstStep =>
        engine.copyToDestination(this.copyWriter, {
          ...options,
          databaseId: this.databaseId,
          sourcePath: this.sourcePath,
          onFirstStep,
        }),
      ),
    )
  }

  private async countCopy<T>(copy: Promise<T>): Promise<T> {
    this.copiesInFlight++
    try {
      return await copy
    } finally {
      this.copiesInFlight--
    }
  }

  schedule(options: BackupScheduleOptions): void {
    const engine = this.require()
    this.cancellers.push(
      engine.schedule(this.copyWriter, {
        ...options,
        databaseId: this.databaseId,
        sourcePath: this.sourcePath,
        runExclusive: this.copies.runAdmitted,
        admitCopy: work => this.admit(work),
      }),
    )
  }

  /**
   * Builds the backup cycle and starts it without awaiting the first turn, which
   * copies the whole database, so that the open can return first. When the start
   * fails, this method passes the error to the `onError` callback in the cycle
   * options.
   */
  startCycle(options: BackupCycleOptions): void {
    const engine = this.require()
    this.cycleOptions = options
    this.lastCycleCheckpoint = undefined
    this.cycle = engine.createCycle({
      ...options,
      databaseId: this.databaseId,
      sourcePath: this.sourcePath,
      runExclusive: op =>
        this.maintenance
          ? this.maintenance(
              async () =>
                this.checkpointRequests > 0 || !this.lastCycleCheckpoint?.emptied || !(await this.cycle?.logEmpty()),
              op,
            )
          : this.runExclusive(op),
      acquireWriter: this.acquireWriter,
      fullCopy: copyOptions => this.copyToDestination(copyOptions),
      admitTurn: work => this.admit(work),
      intervalPhase: () => this.phase,
      keyId: this.keyId,
      onCheckpoint: result => this.recordCycleCheckpoint(result),
      onEmptied: writer => this.readEmptiedLog(writer),
    })
    this.cycleStarted = this.cycle.start().catch(err => {
      const onError = options.onError
      if (!onError) return
      invokeCallerCallback(() => onError(err instanceof Error ? err : new SirannonError(String(err), 'BACKUP_ERROR')))
    })
  }

  captureChanges(): Promise<BackupRunReport | undefined> {
    const cycle = this.requireCycle()
    return this.cycleStarted.then(() => cycle.runOnce())
  }

  private async readEmptiedLog(writer: SQLiteConnection): Promise<void> {
    for (const turn of [...this.emptiedLogTurns]) {
      if (!turn.settled) await turn.read(writer)
    }
  }

  /**
   * Takes one turn of the backup cycle, and calls an operation with the writer once that turn captures the write-ahead
   * log and empties it.
   *
   * @param whenEmptied - Receives the writer while no other operation holds it.
   * @returns What `whenEmptied` returns as soon as it settles, or `null` when the turn leaves frames in the log and
   * when the database has no cycle yet.
   */
  captureLog<T>(whenEmptied: (writer: SQLiteConnection) => Promise<T | null>): Promise<T | null> {
    const cycle = this.cycle
    if (cycle === null) return Promise.resolve(null)
    return new Promise((resolve, reject) => {
      const turn: EmptiedLogTurn = {
        settled: false,
        read: async writer => {
          turn.settled = true
          await whenEmptied(writer).then(resolve, reject)
        },
      }
      this.emptiedLogTurns.add(turn)
      this.checkpointRequests++
      this.cycleStarted
        .then(() => cycle.runOnce())
        .then(() => resolve(null), reject)
        .finally(() => {
          turn.settled = true
          this.emptiedLogTurns.delete(turn)
          this.checkpointRequests--
        })
    })
  }

  async checkpoint(): Promise<CheckpointResult> {
    const cycle = this.cycle
    if (!cycle) return this.checkpointWriter()
    this.checkpointRequests++
    try {
      return await this.checkpointThroughCycle(cycle)
    } finally {
      this.checkpointRequests--
    }
  }

  private async checkpointWriter(): Promise<CheckpointResult> {
    const outcome: { result?: CheckpointResult } = {}
    await this.runExclusive(async () => {
      outcome.result = await checkpointLogWithoutWaiting(this.acquireWriter())
    })
    if (outcome.result === undefined) {
      throw new SirannonError(`The checkpoint of database '${this.databaseId}' returned no result`, 'INTERNAL_ERROR')
    }
    return outcome.result
  }

  private recordCycleCheckpoint(result: CheckpointResult): void {
    this.cycleCheckpoints++
    this.lastCycleCheckpoint = result
  }

  private async checkpointThroughCycle(cycle: BackupCycle): Promise<CheckpointResult> {
    await this.cycleStarted
    const before = this.cycleCheckpoints
    for (let turn = 0; turn < CYCLE_TURNS_PER_CHECKPOINT && this.cycleCheckpoints === before; turn++) {
      await cycle.runOnce()
    }
    const result = this.lastCycleCheckpoint
    if (this.cycleCheckpoints === before || result === undefined) {
      const skip = cycle.status().lastSkip
      throw new SirannonError(
        `Database '${this.databaseId}' takes its checkpoints in the backup cycle, and the cycle ran none on this turn${skip ? `: ${skip.message}` : ''}`,
        'BACKUP_ERROR',
      )
    }
    return { ...result }
  }

  chains(): Promise<BackupChain[]> {
    return this.requireCycle().chains()
  }

  status(): BackupCycleStatus {
    return this.requireCycle().status()
  }

  location(): BackupChainLocation {
    const options = this.cycleOptions
    if (!options) {
      throw new SirannonError(
        `Database '${this.databaseId}' opened without the backups option, so it captures no change log and extends no chain`,
        'BACKUP_UNSUPPORTED',
      )
    }
    return {
      destination: options.destination,
      chainName: options.chainName ?? DEFAULT_CHAIN_NAME,
      stagingDir: options.stagingDir ?? defaultStagingDir(this.sourcePath),
      ...(options.destinationTimeoutMs === undefined ? {} : { destinationTimeoutMs: options.destinationTimeoutMs }),
    }
  }

  verify(name: string): Promise<BackupVerifyResult> {
    return this.requireCycle().verify(name)
  }

  async restorePlan(moment: number): Promise<BackupRestorePlan> {
    return planBackupRestore(await this.chains(), moment)
  }

  async piecesSafeToDelete(options?: BackupSafeToDeleteOptions): Promise<BackupChainRecord[]> {
    return backupPiecesSafeToDelete(await this.chains(), options)
  }

  /** Stops the backup cycle after one last capture, which sends the writes made since the previous turn to the destination. */
  async stopCycle(): Promise<void> {
    if (!this.cycle) return
    const cycle = this.cycle
    await this.cycleStarted
    await cycle.stop()
  }

  /**
   * Stops the backup cycle after one last capture, ahead of a key change that replaces the file.
   *
   * @returns `true` when a cycle was running, which {@link DatabaseBackupController.resumeCycle} starts again.
   */
  async pauseCycle(): Promise<boolean> {
    if (!this.cycle || !this.cycleOptions) return false
    await this.stopCycle()
    return true
  }

  /**
   * Stops new backup copies from starting ahead of a key change that replaces the file, and waits until SQLite has
   * stopped writing every copy that started before, so that no copy reads pages from both files.
   */
  pauseCopies(): Promise<void> {
    return this.copies.pause()
  }

  /** Lets backup copies start again once a key change has replaced the file or given up. */
  resumeCopies(): void {
    this.copies.resume()
  }

  /**
   * Drops the chain that the paused backup cycle extended, so that the cycle starts a new chain with a full copy
   * whenever it starts again, including in a process that starts after a crash during the key change.
   */
  async forgetPausedChain(): Promise<void> {
    await this.cycle?.forgetChain()
  }

  /**
   * Starts the backup cycle again after a key change, on a new chain whose first piece is a full copy when the file
   * now holds ciphertext under another key.
   *
   * @param options - Whether the cycle starts a new chain.
   */
  async resumeCycle(options: { newChain: boolean }): Promise<void> {
    const cycleOptions = this.cycleOptions
    if (!cycleOptions) return
    if (options.newChain) await this.cycle?.forgetChain()
    this.startCycle(cycleOptions)
  }

  cancelAll(): void {
    for (const cancel of this.cancellers) {
      try {
        cancel()
      } catch {}
    }
    this.cancellers.length = 0
  }
}
