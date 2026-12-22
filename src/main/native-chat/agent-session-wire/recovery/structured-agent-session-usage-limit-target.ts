import type { UsageLimitContinueDeps } from './structured-agent-session-usage-limit-continue-deps'
import type { UsageLimitAttributionBinding } from './structured-agent-session-usage-limit-relaunch'
import type { StructuredAgentSessionHostDeps } from '../host/structured-agent-session-host-types'
import type { AgentSessionRecordStore } from '../../../runtime/agent-session/records/agent-session-record-store'
import type { TargetAccount } from '../../../runtime/agent-session/launch/structured-agent-account-route'
import type { RestartSelection } from '../host/structured-agent-session-account-move-transition'
import { agentSessionFailureFact } from '../../../../shared/agent-session/failures/agent-session-failure'
import { agentSessionFailureWords } from '../../../../shared/agent-session/failures/agent-session-failure-words'

/** Remember a failed check at the actual launch or delivery barrier. Rechecking after
 * an unrelated failure could misclassify that failure as safe to retry. */
export class UsageLimitTarget implements TargetAccount {
  readonly accountId: string | null
  stale = false

  constructor(private readonly target: TargetAccount) {
    this.accountId = target.accountId
  }

  current = () => {
    this.stale ||= !this.target.current()
    return !this.stale
  }
}

export function staleUsageLimitRejection(
  selection: RestartSelection | undefined,
  id: string | null
) {
  if (
    selection?.messageId !== id ||
    !('targetAccount' in selection) ||
    !(selection.targetAccount instanceof UsageLimitTarget) ||
    !selection.targetAccount.stale
  ) {
    return undefined
  }
  return agentSessionFailureWords(
    agentSessionFailureFact('notDelivered', {
      neverReachedAgent: true,
      refusal: {
        code: 'agent_session_operation_invalid',
        details: { reason: 'continuationSuperseded' }
      }
    }),
    { surface: 'rejection', retryControl: true }
  )
}

export type AttributionHost = Pick<
  StructuredAgentSessionHostDeps,
  'launchAccountHome' | 'usageLimitAutoContinue'
> & { store: Pick<AgentSessionRecordStore, 'getRecord'> }

type Supplier = NonNullable<UsageLimitContinueDeps['moveTarget']>
type Request = Parameters<Supplier>[0]
type Binding = UsageLimitAttributionBinding & { choice?: ReturnType<Supplier> }

export function attributionBinding(
  record: Request['record'] | null | undefined,
  auto: AttributionHost['usageLimitAutoContinue']
): Binding {
  return {
    witness: record ? auto?.accountWitness?.(record.provider) : undefined,
    launchFence: record?.launchedAccount?.fence,
    runtimeFence: record?.lease?.runtimeFence
  }
}

/** A destination naming the account that hit the limit keeps its own hold and usage reading. */
export function chooseUsageLimitTarget(
  supplier: Supplier | undefined,
  record: Request['record'],
  cut: Request['cut'],
  binding: Binding,
  hitAccountId: string | null | undefined
): boolean {
  const { provider } = record
  if (!supplier || (provider !== 'claude' && provider !== 'codex')) {
    return false
  }
  binding.choice = { kind: 'wait' }
  const choice = supplier({ record, provider, cut, binding })
  binding.choice = choice
  return choice.kind === 'move' && choice.target.accountId === hitAccountId
}
