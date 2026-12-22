import { isDeepStrictEqual as same } from 'node:util'
import type { AgentSessionRecord } from '../../../../shared/agent-session/lifecycle/agent-session-record'
import type { AgentJournalCursor } from '../../../../shared/agent-session/journal/agent-session-journal-identity'
import { structuredAgentAccountRoute } from '../../../runtime/agent-session/launch/structured-agent-account-route'
import { commitAccountMove } from '../../../runtime/agent-session/records/agent-session-account-move'

import { structuredAgentSessionHostRestartResumeSurfaces } from '../recovery/structured-agent-session-restart-resume-wiring'
import {
  continuationDeps,
  startStructuredAgentSessionContinuation,
  RestartContinuationSupersededError
} from '../recovery/structured-agent-session-restart-continuation'
import type { StructuredAgentSessionHostContextSource } from './structured-agent-session-host-contexts'
import type { StructuredAgentSessionHost as Host } from './structured-agent-session-host'
import {
  type captureMoveQueue,
  moveTurnState,
  checkMoveWork
} from './structured-agent-session-account-move-queue'
import { moveExitProved, stopWriter } from './structured-agent-session-account-move-exit'
import {
  type AccountMove,
  type Result,
  verifiedSuccessor,
  admitMove,
  moving
} from './structured-agent-session-account-move-transition'

const stale: Result = { outcome: 'superseded' }
const refused: Result = { outcome: 'refused' }
const interrupted: Result = { outcome: 'interrupted-without-resume' }

export async function moveAccount(
  host: Host,
  h: Omit<StructuredAgentSessionHostContextSource, 'eventRecovery'>,
  input: AccountMove
): Promise<Result> {
  const { record, child, turn, facts, accountId, operationId } = input
  const { sessionId: id } = record
  const { sessions, runtimeState: runtime, clientDelivery: client, deps, lifetime } = h
  const { store } = deps
  const read = () => store.getRecord(id)
  const session = sessions.get(id)
  const key = session ?? record
  const remaining = () => Math.max(0, Math.ceil(input.deadline - Date.now()))
  const signal = AbortSignal.any([input.signal, lifetime.signal, AbortSignal.timeout(remaining())])
  let owned = false
  let cut = false
  let released: AgentSessionRecord | undefined
  let boundary: AgentJournalCursor | undefined
  let queue: Awaited<ReturnType<typeof captureMoveQueue>> | undefined
  const current = () =>
    owned &&
    !signal.aborted &&
    remaining() > 0 &&
    input.current() &&
    !input.hasActiveWorkerDispatch(id) &&
    !deps.hasOpenDispatch?.(record) &&
    sessions.get(id) === session &&
    !session?.switchCommand &&
    !session?.restartResume &&
    facts.availability.get(accountId) === 'available'
  const quiet = () =>
    current() &&
    !runtime.hasPendingIngress(id) &&
    !runtime.hasDeliveryWork(id) &&
    !runtime.acquireAborts.has(id) &&
    !client.childWorkOpen(id) &&
    !h.tasks.hasPendingAttach(id)
  const unchanged = () =>
    quiet() &&
    same(read(), record) &&
    same(input.cursor, session?.journal.cursor()) &&
    !session?.child?.close &&
    !session?.child?.outcomeLost
  // The status publisher can refresh the ended turn preview after release.
  const vacant = () =>
    quiet() &&
    !session?.child &&
    same({ ...read(), lastTurn: null }, { ...released, lastTurn: null })
  const release = () => {
    if (owned) {
      owned = false
      moving.delete(key)
      if (session && child) {
        host.wakeQueuedMessages(id)
      }
    }
  }
  const prepare = async (): Promise<Result | undefined> => {
    if (signal.aborted || moving.has(key)) {
      return stale
    }
    const refusal = admitMove(input, deps, session)
    if (refusal) {
      return refusal
    }
    moving.add(key)
    owned = true
    signal.addEventListener('abort', release, { once: true })
    if (!unchanged()) {
      return stale
    }
    const attempt = { accountId }
    if (session) {
      const { journal } = session
      const inspected = await checkMoveWork(host, journal, input)
      if ('outcome' in inspected) {
        return inspected
      }
      queue = inspected
    }
    if (!unchanged() || (child && !(await stopWriter(h, input, unchanged)))) {
      return stale
    }
    released = store.requireWritableRecord(id)
    if (turn && session && queue) {
      const state = await moveTurnState(session.journal, turn, record.lease.runtimeFence)
      if (state !== 'success') {
        if (state !== 'interrupted') {
          return refused
        }
        cut = true
        if (!(await queue.hold(released.lease.runtimeFence))) {
          return interrupted
        }
      }
    }
    if (
      !vacant() ||
      session?.lastEndedChild?.outcomeLost ||
      !same(record.providerHandleChain, released.providerHandleChain) ||
      !same(record.launchedAccount, released.launchedAccount) ||
      !same(record.pendingAccountMove, released.pendingAccountMove) ||
      !(await moveExitProved(released, remaining(), record)) ||
      !vacant()
    ) {
      return refused
    }
    if (
      structuredAgentAccountRoute(released, { ...facts, live: false, attempt }).kind !== 'account'
    ) {
      return stale
    }
    if (cut) {
      boundary = session?.journal.cursor()
      return
    }
    if (session && ((await host.currentWork(id))?.working() || !(await queue?.unchanged()))) {
      return stale
    }
    const saved = await commitAccountMove(store, released, attempt, () => {
      if (!vacant()) {
        throw new RestartContinuationSupersededError()
      }
    })
    return saved?.accountId === accountId && saved.launchFence === record.launchedAccount?.fence
      ? { outcome: 'assigned' }
      : refused
  }
  try {
    const early = await host.serialize(id, prepare)
    if (early) {
      return early
    }
    if (!session || !released || !turn || !queue) {
      return interrupted
    }
    const { journal } = session
    const fence = () => store.getConversation(id)?.currentFence ?? null
    const stop = journal.stopMarks.revision()
    const sends = store.admittedSendCount(id)
    const targetAccount = {
      accountId,
      current: () =>
        current() &&
        journal.stopMarks.revision() === stop &&
        store.admittedSendCount(id) <= sends + 1 &&
        read()?.providerHandleChain.at(-1)?.handle.nativeId ===
          record.providerHandleChain.at(-1)?.handle.nativeId
    }
    const ready = () => vacant() && same(boundary, journal.cursor())
    const surfaces = structuredAgentSessionHostRestartResumeSurfaces(host, client, h.now, signal)
    const held = queue
    const options = continuationDeps(
      { ...surfaces, sessions, logger: deps.logger, conversationFence: fence },
      async () =>
        ready() &&
        (await held.unchanged()) &&
        (await moveTurnState(journal, turn, record.lease.runtimeFence)) === 'interrupted' &&
        ready(),
      {
        move: {
          targetAccount,
          expectedContinuationLaunch: {
            runtimeFence: released.lease.runtimeFence,
            launchFence: record.launchedAccount?.fence
          },
          admitting: () => {
            if (!ready()) {
              throw new RestartContinuationSupersededError()
            }
          }
        }
      }
    )
    options.liftRestartHold = async () => {}
    const started = await startStructuredAgentSessionContinuation(options, id, {}, operationId)
    const verdict =
      'done' in started
        ? started.done
        : ((await started.verdict(signal)) ?? (await started.settleUnanswered()))
    if (!current()) {
      return stale
    }
    if (verdict.outcome !== 'continued' || !verifiedSuccessor(targetAccount, session, read())) {
      return interrupted
    }
    return await host.serialize(id, async (): Promise<Result> => {
      if (!verifiedSuccessor(targetAccount, session, read())) {
        return stale
      }
      await held.release(fence()!, () => verifiedSuccessor(targetAccount, session, read()))
      return { outcome: 'continued' } as const
    })
  } catch (error) {
    return error instanceof RestartContinuationSupersededError
      ? stale
      : cut
        ? interrupted
        : { outcome: 'failed' }
  } finally {
    signal.removeEventListener('abort', release)
    release()
  }
}
