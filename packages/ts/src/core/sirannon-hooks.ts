import { HookRegistry } from './hooks/registry.js'
import type { HookDispose } from './hooks/types.js'
import type {
  AfterQueryHook,
  BeforeConnectHook,
  BeforeQueryHook,
  DatabaseCloseHook,
  DatabaseOpenHook,
  HookConfig,
} from './types.js'

/**
 * Gives a registry the methods that register hooks for every one of its databases.
 *
 * Create a registry through {@link Sirannon}, which extends this class.
 *
 * @public
 */
export class SirannonHooks {
  private readonly _hookRegistry: HookRegistry

  protected constructor(hooks: HookConfig | undefined) {
    this._hookRegistry = new HookRegistry(hooks)
  }

  /** @internal */
  get hookRegistry(): HookRegistry {
    return this._hookRegistry
  }

  /**
   * Registers a hook that Sirannon calls before each statement on every database in this registry; throw from the hook to reject the statement.
   *
   * @param hook - The hook, which Sirannon calls with the statement, its parameters, and its read or write concern.
   * @returns A function that removes the hook.
   */
  onBeforeQuery(hook: BeforeQueryHook): HookDispose {
    return this._hookRegistry.register('beforeQuery', hook)
  }

  /**
   * Registers a hook that Sirannon calls after each statement on every database in this registry.
   *
   * @param hook - The hook, which Sirannon calls with the statement and its duration.
   * @returns A function that removes the hook.
   */
  onAfterQuery(hook: AfterQueryHook): HookDispose {
    return this._hookRegistry.register('afterQuery', hook)
  }

  /**
   * Registers a hook that Sirannon calls before it opens a database.
   *
   * @param hook - The hook, which Sirannon calls with the database identifier and file path.
   * @returns A function that removes the hook.
   */
  onBeforeConnect(hook: BeforeConnectHook): HookDispose {
    return this._hookRegistry.register('beforeConnect', hook)
  }

  /**
   * Registers a hook that Sirannon calls once a database is open.
   *
   * @param hook - The hook, which Sirannon calls with the database identifier and file path.
   * @returns A function that removes the hook.
   */
  onDatabaseOpen(hook: DatabaseOpenHook): HookDispose {
    return this._hookRegistry.register('databaseOpen', hook)
  }

  /**
   * Registers a hook that Sirannon calls once a database is closed.
   *
   * @param hook - The hook, which Sirannon calls with the database identifier and file path.
   * @returns A function that removes the hook.
   */
  onDatabaseClose(hook: DatabaseCloseHook): HookDispose {
    return this._hookRegistry.register('databaseClose', hook)
  }
}
