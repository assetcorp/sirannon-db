/**
 * How long an interactive transaction on a WebSocket can stay open before the server rolls it back.
 *
 * @public
 */
export interface InteractiveTransactionLimits {
  /** The milliseconds that a transaction can wait for its next statement; the default is 5_000. */
  idleTimeoutMs?: number
  /** The milliseconds that a transaction can stay open from its `begin`; the default is 15_000. */
  timeoutMs?: number
}
