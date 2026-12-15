import { mkdir, rm, stat } from 'node:fs/promises'
import { SirannonError } from '../errors.js'
import { type BackupChain, DEFAULT_CHAIN_NAME, hasLaterChain, readBackupChains } from './chain.js'
import { captureAndCheckpointTurn, stagedCapturePath } from './cycle-capture.js'
import { decideBackupTurn, previousRunStillActive, startsAFreshChain, unclaimableChainList } from './cycle-guard.js'
import {
  type BackupCycleRequest,
  DEFAULT_BACKUP_NAME_PREFIX,
  DEFAULT_CAPTURE_INTERVAL_MS,
  DEFAULT_FULL_COPY_INTERVAL_MS,
  defaultStagingDir,
} from './cycle-options.js'
import { BackupTurnLog } from './cycle-reporting.js'
import { BackupCycleTimer, SerialTurns } from './cycle-scheduling.js'
import {
  confirmChainStillListed,
  releaseChainPastLogLimit,
  type StandDownRequest,
  standDownFromChain,
} from './cycle-standdown.js'
import { type BackupCycleState, readCycleState, removeCycleState, writeCycleState } from './cycle-state.js'
import type { BackupCycleStatus } from './cycle-status.js'
import { beginReplacementChain, sendStagedCapture } from './cycle-transfer.js'
import type { BackupNodePreference, BackupSkip } from './preferred-node.js'
import type { BackupRunReport } from './report.js'
import { type BackupVerifyResult, verifyBackupRecord } from './verify.js'
import { logPathFor } from './wal-log.js'

/**
 * Captures the write-ahead log of a database and then checkpoints it, on the
 * interval that the operator sets.
 *
 * The capture must come first, because a checkpoint lets SQLite overwrite
 * frames that Sirannon has yet to capture, and SQLite reports success either
 * way. A failed capture therefore also skips the checkpoint after it.
 *
 * Sirannon creates the cycle for a database from its `backups` option.
 *
 * @public
 */
export class BackupCycle {
  private readonly chainName: string
  private readonly namePrefix: string
  private readonly stagingDir: string
  private readonly logPath: string
  private readonly intervalMs: number
  private readonly fullCopyIntervalMs: number
  private readonly preferredNode: BackupNodePreference

  private readonly timer = new BackupCycleTimer()
  private state: BackupCycleState | null = null
  private queued: Promise<BackupRunReport | undefined> | null = null
  private readonly turns = new SerialTurns()
  private started = false
  private verified = false
  private busy = false
  private idleRequest = false
  private captured = false
  private sendRefused = false
  private stopped = false
  private readonly request: BackupCycleRequest
  private readonly turnLog: BackupTurnLog

  /** @internal */
  constructor(request: BackupCycleRequest) {
    this.logPath = logPathFor(request.sourcePath)
    this.turnLog = new BackupTurnLog(request, this.logPath)
    this.request = {
      ...request,
      onRun: report => this.turnLog.ran(report),
      onProgress: progress => this.turnLog.progressed(progress),
    }
    this.chainName = request.chainName ?? DEFAULT_CHAIN_NAME
    this.namePrefix = request.namePrefix ?? DEFAULT_BACKUP_NAME_PREFIX
    this.stagingDir = request.stagingDir ?? defaultStagingDir(request.sourcePath)
    this.intervalMs = request.intervalMs ?? DEFAULT_CAPTURE_INTERVAL_MS
    this.fullCopyIntervalMs = request.fullCopyIntervalMs ?? DEFAULT_FULL_COPY_INTERVAL_MS
    this.preferredNode = request.preferredNode ?? 'replica'
  }

  /**
   * Resumes the chain that the state file records, or starts a new chain with a
   * full copy, and then repeats the turn on the interval. On a resumed chain,
   * Sirannon takes an ordinary turn straight away, so it sends the frames written
   * while this node was down to the destination before the first interval ends.
   */
  async start(): Promise<void> {
    await mkdir(this.stagingDir, { recursive: true })
    this.state = (await readCycleState(this.stagingDir)) ?? null
    this.started = true
    const unclaimable = unclaimableChainList(this.request, this.chainName)
    if (unclaimable) this.report(unclaimable)
    await this.runTurn(async () => {
      try {
        if (!(await this.takesTheTurn())) return
        await this.turnOrStartOver()
      } catch (err) {
        this.report(err)
      }
    })
    if (!this.stopped) this.timer.arm(this.intervalMs, () => void this.tick(), this.request.intervalPhase?.())
  }

  /** Returns whether the file holds no log frames.
   * @internal
   */
  async logEmpty(): Promise<boolean> {
    if (this.state?.cursor?.checkpointed === false || this.state?.pending) return false
    return stat(this.logPath).then(
      info => info.size === 0,
      (error: NodeJS.ErrnoException) => error.code === 'ENOENT',
    )
  }

  /** Returns whether the writer can close without discarding changes.
   * @internal
   */
  async canReleaseWriter(): Promise<boolean> {
    return (await this.logEmpty()) && this.started && !this.stopped && !this.busy && !this.state?.pending
  }

  /** Combines repeated idle requests from a replication group between scheduled backups.
   * @internal
   */
  async captureOnIdle(): Promise<void> {
    if (!this.started || this.stopped || this.busy || this.queued || this.intervalMs <= 0 || this.idleRequest) return
    const { lastError, lastRun } = this.status()
    if (lastError && (lastRun?.finishedAt ?? 0) <= lastError.at) return
    this.idleRequest = !!this.request.replicationGroup && this.request.maxUncapturedLogBytes === undefined
    await this.runOnce()
  }

  /**
   * Sends any staged capture, captures new frames, and checkpoints the log.
   * Calls during a turn share one queued turn. Other nodes in the group report a skip.
   * @returns The report of what the turn writes, or undefined where it writes nothing.
   */
  runOnce(): Promise<BackupRunReport | undefined> {
    const queued = this.queued
    if (queued) return queued

    const turn = this.runTurn(async () => {
      this.queued = null
      if (!(await this.takesTheTurn())) return undefined
      return this.turnOrStartOver()
    })
    this.queued = turn
    return turn
  }

  /** Sends the remaining writes to the destination before the database closes. */
  async stop(): Promise<void> {
    if (this.stopped) return
    this.stopped = true
    this.timer.disarm()
    await this.runTurn(async () => {
      if (!this.state) return
      try {
        if (!(await this.takesTheTurn())) return
        await this.turn()
        const state = this.state
        if (!state) return
        state.closedCleanly = state.pending === null
        await writeCycleState(this.stagingDir, state)
      } catch (err) {
        this.report(err)
      }
    })
  }

  /**
   * Returns every chain at the destination.
   *
   * @returns Every chain, newest first, each with its full copy and its change pieces.
   */
  chains(): Promise<BackupChain[]> {
    return readBackupChains(this.request.destination, this.chainName)
  }

  /**
   * Returns what the cycle is doing now and the outcome of its recent turns.
   *
   * It returns straight away, both during a long full copy and between turns.
   *
   * @returns Whether a turn is in progress, the progress of that turn, and the last run, skip, and failure.
   */
  status(): BackupCycleStatus {
    return this.turnLog.read(this.state?.chainId)
  }

  /**
   * Reads one backup from the destination and checks it against its record in
   * the chains at that destination.
   *
   * @param name - The name that Sirannon stores the backup under.
   * @returns The number of pieces read, their total size in bytes, and the fingerprint where the record holds one.
   */
  async verify(name: string): Promise<BackupVerifyResult> {
    return verifyBackupRecord(this.request.destination, await this.chains(), name)
  }

  private runTurn<T>(op: () => Promise<T>): Promise<T> {
    return this.turns.run<T>(async () => {
      this.busy = true
      this.captured = false
      this.sendRefused = false
      this.turnLog.turnStarted()
      try {
        return await op()
      } catch (err) {
        if (!this.turnLog.hasAnnounced(err)) this.report(err)
        throw err
      } finally {
        if (!this.captured) await this.releaseLogPastLimit()
        this.busy = false
        this.turnLog.turnFinished()
      }
    }, this.request.admitTurn)
  }

  /** The callbacks and paths that the stand-down code uses to release the chain of this cycle. */
  private get standDownRequest(): StandDownRequest {
    return {
      request: this.request,
      logPath: this.logPath,
      holdsChain: () => this.state !== null,
      sendStagedCapture: () => this.sendWaitingCapture(),
      forgetChain: async () => {
        await this.discardState()
        await removeCycleState(this.stagingDir)
        this.verified = false
      },
      report: err => this.report(err),
    }
  }

  /** Empties the log when this turn captures nothing from it and it has grown past the limit that the operator sets. */
  private async releaseLogPastLimit(): Promise<void> {
    if (this.stopped) return
    try {
      if (await releaseChainPastLogLimit(this.standDownRequest)) this.captured = true
    } catch (err) {
      this.report(err)
    }
  }

  /**
   * Returns whether this node takes the turn that it is starting. Where the
   * replication group takes its backups from another node, this node stands
   * down from its chain and empties its log. Where Sirannon cannot read the
   * group, this node keeps its chain and its log as they are, because no backup
   * holds the frames that it has yet to capture.
   */
  private async takesTheTurn(): Promise<boolean> {
    const decision = await decideBackupTurn(this.request.replicationGroup, this.preferredNode)
    if (decision.runs) return true
    if (decision.skip?.reason === 'group-unavailable') this.idleRequest = false
    await this.reportSkip(decision.skip)
    if (decision.skip?.reason === 'not-preferred') {
      try {
        if (await standDownFromChain(this.standDownRequest)) this.captured = true
      } catch (err) {
        this.report(err)
      }
    }
    return false
  }

  /** Reports a skipped turn when the decision carries a reason for it. */
  private async reportSkip(skip: BackupSkip | undefined): Promise<void> {
    if (skip) await this.turnLog.skipped(skip)
  }

  private async tick(): Promise<void> {
    if (this.stopped) return
    this.idleRequest = false
    if (this.busy) {
      await this.reportSkip(previousRunStillActive())
      return
    }
    await this.runOnce().catch(() => {})
  }

  private async verifyChain(): Promise<void> {
    this.verified = await confirmChainStillListed({
      request: this.request,
      chainName: this.chainName,
      state: this.state,
      verified: this.verified,
      discardState: () => this.discardState(),
      report: err => this.report(err),
    })
  }

  /** Drops the chain that this stopped cycle extended, so that the next cycle starts a new chain with a full copy. */
  forgetChain(): Promise<void> {
    return this.runTurn(async () => {
      await this.discardState()
      await removeCycleState(this.stagingDir)
    })
  }

  private async discardState(): Promise<void> {
    const pending = this.state?.pending
    if (pending) await rm(stagedCapturePath(this.stagingDir, pending.sequence), { force: true })
    this.state = null
  }

  private async turnOrStartOver(): Promise<BackupRunReport | undefined> {
    try {
      return await this.turn()
    } catch (err) {
      if (startsAFreshChain(err)) {
        const broken = this.state?.chainId
        this.reportAgainstChain(err, broken)
        await this.replaceChain().catch(chainErr => this.reportAgainstChain(chainErr, broken))
      }
      throw err
    }
  }

  private async turn(): Promise<BackupRunReport | undefined> {
    if (!this.started) throw new SirannonError('The backup cycle has not started', 'BACKUP_ERROR')

    await this.verifyChain()
    const state = this.state
    if (!state) return this.replaceChain()

    let last = await this.sendWaitingCapture()
    if (
      Date.now() - state.chainStartedAt >= this.fullCopyIntervalMs ||
      (this.request.replicationGroup && (await hasLaterChain(this.request.destination, this.chainName, state)))
    ) {
      return (await this.replaceChain()) ?? last
    }

    await this.captureAndCheckpoint()
    last = (await this.sendWaitingCapture()) ?? last
    return last
  }

  private report(err: unknown): void {
    this.turnLog.failed(err, this.state?.chainId)
  }

  /** Records a failure against a chain that the cycle may already have released. */
  private reportAgainstChain(err: unknown, chainId: string | undefined): void {
    this.turnLog.failed(err, chainId)
  }

  private async replaceChain(): Promise<BackupRunReport | undefined> {
    const previousChainId = this.state?.chainId
    await this.discardState()

    const begun = await beginReplacementChain(
      this.request,
      this.chainName,
      this.namePrefix,
      this.stagingDir,
      previousChainId,
    )

    this.verified = false
    this.state = begun.state
    this.captured = true
    this.request.onRun?.(begun.report)
    return begun.report
  }

  private async captureAndCheckpoint(): Promise<void> {
    const state = this.state
    if (!state) return

    await captureAndCheckpointTurn({
      request: this.request,
      state,
      logPath: this.logPath,
      stagingDir: this.stagingDir,
      namePrefix: this.namePrefix,
    })
    this.captured = true
  }

  /**
   * Sends the capture staged against the chain that this cycle holds. Once the
   * destination refuses a capture, Sirannon skips the send for the rest of the
   * turn, because a second try would wait out the destination deadline again
   * and delay every turn queued after it.
   */
  private async sendWaitingCapture(): Promise<BackupRunReport | undefined> {
    if (this.sendRefused) return undefined
    try {
      return await sendStagedCapture(this.request, this.chainName, this.stagingDir, this.state)
    } catch (err) {
      this.sendRefused = true
      throw err
    }
  }
}
