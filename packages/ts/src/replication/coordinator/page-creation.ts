import type { PagePosition } from '../../core/driver/pages.js'

export const createPageBase = Symbol('sirannon.replication.create-page-base')

export interface PageCreation {
  [createPageBase]?: () => Promise<PagePosition>
}
