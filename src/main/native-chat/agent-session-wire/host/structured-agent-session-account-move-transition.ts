import {
  launchedAgentSessionAccount,
  type AgentSessionLaunchAccountProof
} from '../../../runtime/agent-session/ownership/agent-session-owner-proof'
import { hostCanStartRecord } from '../providers/structured-agent-session-provider-support'
import { validAccountId } from '../../../runtime/agent-session/records/agent-session-account-move'
import type { StructuredAgentSessionHostDeps as Deps } from './structured-agent-session-host-types'
import { agentSessionLeaseAdmitsWriter } from '../../../../shared/agent-session/lifecycle/leases/agent-session-lease-adjudication'
import { LOCAL_EXECUTION_HOST_ID } from '../../../../shared/execution-host/execution-host'
import type { AgentJournalCursor } from '../../../../shared/agent-session/journal/agent-session-journal-identity'
import type { MoveTurn } from './structured-agent-session-account-move-queue'
import { structuredAgentAccountRoute } from '../../../runtime/agent-session/launch/structured-agent-account-route'
import { isDeepStrictEqual } from 'node:util'
import type { TargetAccount } from '../../../runtime/agent-session/launch/structured-agent-account-route'
import type { AgentSessionRecord } from '../../../../shared/agent-session/lifecycle/agent-session-record'
import type { RestartAccountCheck } from '../providers/structured-agent-session-adapter'
import type {
  StructuredAgentSessionHostSession as Session,
  StructuredAgentSessionProviderChildIdentity as Child
} from './structured-agent-session-host-types'
import { sameProviderChild } from './structured-agent-session-provider-child'

export type RestartSelection = { messageId: string; cardId?: string } & (
  | { current: RestartAccountCheck }
  | { targetAccount: TargetAccount }
)

type Proof = { session: Session; child?: Child; account?: AgentSessionRecord['launchedAccount'] }
const proofs = new WeakMap<TargetAccount, Proof>()

export function bindTarget(session: Session, target: TargetAccount) {
  if (proofs.has(target)) {
    throw new Error('agent_session_ownership_unknown')
  }
  proofs.set(target, { session })
  return target
}

export function recordSuccessor(
  target: TargetAccount,
  record: AgentSessionRecord,
  generation: string,
  launchAccount: AgentSessionLaunchAccountProof,
  fence: number
) {
  const proof = proofs.get(target)
  if (!proof) {
    return
  }
  if (
    proof.child ||
    !target.current() ||
    !record.launchedAccount ||
    !generation ||
    record.lease.runtimeFence !== fence ||
    !agentSessionLeaseAdmitsWriter(record.lease) ||
    !isDeepStrictEqual(
      record.launchedAccount,
      launchedAgentSessionAccount(record, { launchAccount, fence })
    )
  ) {
    throw new Error('agent_session_ownership_unknown')
  }
  proof.child = { fence: record.lease.runtimeFence, generation }
  proof.account = record.launchedAccount
}

export function verifiedSuccessor(
  target: TargetAccount,
  session: Session,
  record: AgentSessionRecord | null | undefined
) {
  const proof = proofs.get(target)
  const child = session.child
  return !!(
    proof?.child &&
    proof.session === session &&
    child &&
    !child.close &&
    sameProviderChild(child, proof.child) &&
    record?.lease.runtimeFence === child.fence &&
    agentSessionLeaseAdmitsWriter(record.lease) &&
    isDeepStrictEqual(proof.account, record.launchedAccount) &&
    isDeepStrictEqual(child.accountHome, proof.account?.accountHome) &&
    target.current()
  )
}
export type Result = {
  outcome:
    | 'assigned'
    | 'continued'
    | 'refused'
    | 'superseded'
    | 'interrupted-without-resume'
    | 'failed'
  reason?: string
}
export type AccountMove = {
  record: AgentSessionRecord
  child?: Child
  cursor?: AgentJournalCursor
  turn?: MoveTurn
  facts: Omit<NonNullable<Parameters<typeof structuredAgentAccountRoute>[1]>, 'attempt' | 'live'>
  accountId: string | null
  operationId: string
  deadline: number
  signal: AbortSignal
  current: () => boolean
  hasActiveWorkerDispatch: (id: string) => boolean
}

export function canStop(
  record: AgentSessionRecord,
  child: Child,
  writer: NonNullable<Session['child']>
) {
  const lease = record.lease
  return (
    !!child.generation &&
    writer.phase === 'ready' &&
    sameProviderChild(writer, child) &&
    child.fence === lease.runtimeFence &&
    agentSessionLeaseAdmitsWriter(lease)
  )
}

export const moving = new WeakSet<object>()
export function admitMove(input: AccountMove, deps: Deps, session?: Session): Result | undefined {
  const { record, child, turn, facts, accountId, operationId } = input
  if (input.hasActiveWorkerDispatch(record.sessionId) || deps.hasOpenDispatch?.(record)) {
    return { outcome: 'refused', reason: 'active-worker' }
  }
  const attempt = { accountId }
  if (
    !validAccountId(accountId) ||
    !/^\d{13}-[0-9a-f]{32}$/.test(operationId) ||
    !hostCanStartRecord(deps, record) ||
    !record.providerHandleChain.length ||
    record.location.executionHostId !== LOCAL_EXECUTION_HOST_ID ||
    structuredAgentAccountRoute(record, {
      ...facts,
      live: !!child,
      ...(!child ? { attempt } : {})
    }).kind !== (child ? 'keep-child' : 'account')
  ) {
    return { outcome: 'refused' }
  }
  if (session?.restartSelection || !!session?.child !== !!child || (turn && !child)) {
    return { outcome: 'superseded' }
  }
  return undefined
}
