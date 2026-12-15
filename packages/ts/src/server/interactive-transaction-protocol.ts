/**
 * The reply to a `begin` message once the server holds the transaction open for the socket.
 *
 * @public
 */
export interface TransactionBeginResponse {
  /** This is always true, because the server replies only once the transaction is open. */
  begun: true
}

/**
 * The reply to a `commit` or a `rollback` message.
 *
 * @public
 */
export interface TransactionEndResponse {
  /** `true` once the transaction committed, and `false` once it rolled back or when the socket held no transaction. */
  committed: boolean
}
