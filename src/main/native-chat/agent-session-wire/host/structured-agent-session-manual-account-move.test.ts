import { readAgentJournalTurn } from '../../../../shared/agent-session/lifecycle/records/agent-session-turn-record'
import { AgentSessionAcquisitionRootExitObservedError } from '../acquisition/structured-agent-session-acquisition-errors'
import { moving } from './structured-agent-session-account-move-transition'
import { expect, it, afterEach, vi } from 'vitest'
import { join } from 'node:path'
import { agentJournalSubmissionKey } from '../../../../shared/agent-session/journal/agent-session-journal-item-key'
import { AGENT_JOURNAL_THREAD_SCOPE } from '../../../../shared/agent-session/journal/agent-session-journal-types'
import {
  QUEUED_RIG_CALLER,
  createQueuedMessageTestRig,
  type QueuedMessageTestRig
} from './testing/structured-agent-session-queued-message-rig.test-fixture'
import {
  HOST_TEST_NOW,
  HOST_TEST_SESSION as id,
  HOST_TEST_THREAD as threadId,
  hostTestOperationId
} from './testing/structured-agent-session-host-test-data.test-fixture'
import { eventually } from './testing/structured-agent-session-queued-message-rig-provider.test-fixture'
import type { AccountMove } from './structured-agent-session-account-move-transition'

let rig: QueuedMessageTestRig
afterEach(async () => {
  await rig?.dispose()
})
async function setup() {
  let root = ''
  rig = await createQueuedMessageTestRig({
    beforeAttach: (_, dir) => {
      root = dir
    },
    restartable: true,
    probeOwner: async () => ({ outcome: 'pid-absent' }),
    wrapAdapter: (adapter) => ({
      ...adapter,
      steeringMode: () => 'queue',
      acquire: async (request) => {
        const acquired = await adapter.acquire(request)
        const accountId = request.targetAccount?.accountId ?? 'a'
        const path = join(root, accountId)
        return {
          ...acquired,
          launchAccount: {
            kind: 'fresh',
            route: 'managed',
            accountId,
            accountHome: { variable: 'CODEX_HOME', path },
            preparedCodexHome: path
          }
        }
      }
    })
  })
  const session = rig.host.collaboratorsForTests().sessions.get(id)!
  await eventually(() => expect(session.child?.phase).toBe('ready'))
  return async (): Promise<AccountMove> => {
    const active = (await rig.host.currentWork(id))?.activeTurn()
    const record = rig.store.requireWritableRecord(id)
    return {
      record,
      hasActiveWorkerDispatch: () => false,
      child: session.child ?? undefined,
      cursor: session.journal.cursor(),
      turn: active
        ? {
            itemId: active.item.itemId,
            turnId: active.turnId,
            userItemId: readAgentJournalTurn(active.item.body)!.userItemId!
          }
        : undefined,
      facts: {
        executionHostId: record.location.executionHostId,
        provider: 'codex',
        hostCredentials: true,
        selectedId: 'b',
        autoSwitch: false,
        availability: new Map([['b', 'available']])
      },
      accountId: 'b',
      operationId: hostTestOperationId(),
      deadline: Date.now() + 5000,
      signal: new AbortController().signal,
      current: () => true
    }
  }
}
async function busy(waiting = true) {
  const snapshot = await setup()
  const work = await rig.workingSend()
  await rig.settleAccepted(work, 'work')
  await rig.journal().appendItem(
    { provider: 'codex', threadId, turnId: 'work', ordinal: 0 },
    {
      kind: 'turn',
      turnId: 'work',
      startedAt: HOST_TEST_NOW,
      userItemId: agentJournalSubmissionKey(work),
      state: 'running'
    },
    { fence: 1, turnScope: AGENT_JOURNAL_THREAD_SCOPE }
  )
  if (!waiting) {
    return snapshot
  }
  for (const text of ['first', 'second', 'mail']) {
    const queued = rig.send(
      text,
      'queue-if-active',
      text === 'mail'
        ? {
            internal: true,
            from: {
              kind: 'agent',
              senders: [],
              orchestration: {
                message: 'mail-notice',
                mailbox: 'term_b',
                dispatchId: null,
                messages: []
              }
            }
          }
        : {}
    )
    expect(await queued.result).toMatchObject({
      ok: true,
      value: { queued: { messageId: queued.id } }
    })
  }
  return snapshot
}
it('saves a sleeping destination without another start and rejects the old revision', async () => {
  const snapshot = await setup()
  const initial = await snapshot()
  expect(await rig.host.moveAccount(initial)).toEqual({ outcome: 'assigned' })
  const cold = await snapshot()
  expect(cold.record.pendingAccountMove).toEqual({ accountId: 'b', launchFence: 1 })
  expect(
    await rig.host.moveAccount({
      ...cold,
      accountId: null,
      facts: { ...cold.facts, availability: new Map([[null, 'available']]) }
    })
  ).toEqual({ outcome: 'assigned' })
  expect((await rig.host.moveAccount(cold)).outcome).toBe('superseded')
  expect(rig.starts).toHaveBeenCalledTimes(1)
})
it('continues the interrupted handle before the original cards', async () => {
  const snapshot = await busy()
  const cards = await rig.drafts()
  expect(cards).toHaveLength(3)
  const input = await snapshot()
  expect(input.turn).toBeDefined()
  const pending = rig.host.moveAccount(input)
  const outcome = await Promise.race([
    pending,
    eventually(() => expect(rig.dispatch).toHaveBeenCalledTimes(2)).then(() => null)
  ])
  expect(outcome).toBeNull()
  expect(rig.dispatch.mock.calls[1][0].clientMessageId).toBe(input.operationId)
  expect((await rig.drafts()).map((c) => c.messageId)).toEqual(cards.map((c) => c.messageId))
  await rig.settleAccepted(input.operationId, 'continued')
  expect(await pending).toEqual({ outcome: 'continued' })
  expect(rig.store.getRecord(id)?.launchedAccount?.accountId).toBe('b')
  expect((await rig.journal().stopMarks.latest())?.event.reason).toBe('host-stop')
  for (const card of cards) {
    await eventually(async () =>
      expect((await rig.handoff(card.messageId))?.handedOverAt).toBeDefined()
    )
    await rig.settleAccepted(await rig.handoffId(card.messageId), card.messageId)
  }
  expect(rig.dispatch.mock.calls.slice(2).map(([call]) => call.clientMessageId)).toEqual(
    await Promise.all(cards.map((c) => rig.handoffId(c.messageId)))
  )
}, 20000)

it('refuses an assigned worker before stopping its writer', async () => {
  const snapshot = await busy()
  const input = await snapshot()
  expect(await rig.host.moveAccount({ ...input, hasActiveWorkerDispatch: () => true })).toEqual({
    outcome: 'refused',
    reason: 'active-worker'
  })
  expect(rig.host.agentRunning(id)).toBe(true)
  expect(await rig.journal().stopMarks.latest()).toBeNull()
})

it('leaves a prior restart pause alone and refuses a stale input watermark', async () => {
  const snapshot = await busy()
  const old = await snapshot()
  await rig.journal().markQueueReopen(1, 'restart')
  const pauses = await rig.journal().queuedMessages.pauses()
  expect(await rig.host.moveAccount(old)).toEqual({ outcome: 'superseded' })
  expect(await rig.host.moveAccount(await snapshot())).toEqual({
    outcome: 'refused',
    reason: 'queue-paused'
  })
  expect(await rig.journal().queuedMessages.pauses()).toEqual(pauses)
  expect(rig.host.agentRunning(id)).toBe(true)
})

it.each(['kill', 'lost'])('leaves cards held without a successor on %s evidence', async (kind) => {
  const snapshot = await busy()
  if (kind === 'kill') {
    rig.closeSession.mockRejectedValueOnce(
      new AgentSessionAcquisitionRootExitObservedError('sent', 'kill-delivered')
    )
  } else {
    rig.closeSession.mockImplementationOnce(async (_, observe) => {
      observe?.({ outcomeLost: true })
      return true
    })
  }
  expect(await rig.host.moveAccount(await snapshot())).toEqual({ outcome: 'refused' })
  await rig.host.wakeQueuedMessages.andDeliver(id)
  expect(rig.starts).toHaveBeenCalledTimes(1)
  expect(await rig.queuePause()).toEqual({ reason: 'restarted' })
})

it('keeps only the saved pause after a crash between stopping and admission', async () => {
  const snapshot = await busy()
  const old = rig.host
  const cards = await rig.drafts()
  const gate = Promise.withResolvers<void>()
  const entered = Promise.withResolvers<void>()
  const original = old.send
  vi.spyOn(old, 'send').mockImplementationOnce(async (...args) => {
    entered.resolve()
    await gate.promise
    return original(...args)
  })
  const cancel = new AbortController()
  const session = old.collaboratorsForTests().sessions.get(id)!
  const pending = old.moveAccount({ ...(await snapshot()), signal: cancel.signal })
  await entered.promise
  expect(moving.has(session)).toBe(true)
  old.stopDelivery()
  await rig.crashRestartHostFromDisk()
  cancel.abort()
  gate.resolve()
  await pending
  expect(moving.has(session)).toBe(false)
  expect(await rig.queuePause()).toEqual({ reason: 'restarted' })
  expect((await rig.drafts()).map((c) => c.messageId)).toEqual(cards.map((c) => c.messageId))
  expect(rig.starts).toHaveBeenCalledTimes(1)
})

it('rejects a late start after revocation without releasing waiting input', async () => {
  const snapshot = await busy()
  const release = rig.holdNextStart()
  const cancel = new AbortController()
  const pending = rig.host.moveAccount({ ...(await snapshot()), signal: cancel.signal })
  await eventually(() => expect(rig.starts).toHaveBeenCalledTimes(2))
  cancel.abort()
  release()
  await pending
  await eventually(() => expect(rig.host.startingSessionIds()).not.toContain(id))
  expect(rig.dispatch).toHaveBeenCalledTimes(1)
  expect(await rig.queuePause()).toEqual({ reason: 'restarted' })
})

it('lets Resume win before admission and never queues a synthetic card', async () => {
  const snapshot = await busy()
  const input = await snapshot()
  const original = rig.host.send
  let resumed = false
  vi.spyOn(rig.host, 'send').mockImplementationOnce(async (...args) => {
    const result = await rig.host.queuedMessagesResume(QUEUED_RIG_CALLER, {
      envelope: {
        ...rig.envelope({}, 'agentSession.queuedMessagesResume', hostTestOperationId()),
        expectedRuntimeFence: rig.store.requireWritableRecord(id).lease.runtimeFence
      }
    })
    resumed = result.ok
    return original(...args)
  })
  expect((await rig.host.moveAccount(input)).outcome).not.toBe('continued')
  expect(resumed).toBe(true)
  expect(await rig.journal().queuedMessages.get(input.operationId)).toBeNull()
  expect(await rig.journal().reads.submission(input.operationId)).toBeUndefined()
  expect(moving.has(rig.host.collaboratorsForTests().sessions.get(id)!)).toBe(false)
})
it('keeps a persisted restart mark if the writer loses its reply', async () => {
  const snapshot = await busy()
  const journal = rig.journal()
  const mark = journal.markQueueReopen.bind(journal)
  vi.spyOn(journal, 'markQueueReopen').mockImplementationOnce(async (...args) => {
    await mark(...args)
    throw new Error('reply lost')
  })
  const input = await snapshot()
  expect(await rig.host.moveAccount(input)).toEqual({ outcome: 'interrupted-without-resume' })
  expect(moving.has(rig.host.collaboratorsForTests().sessions.get(id)!)).toBe(false)
  expect(await rig.queuePause()).toEqual({ reason: 'restarted' })
  expect(await rig.drafts()).toHaveLength(3)
  expect(rig.starts).toHaveBeenCalledTimes(1)
})
it('settles one unanswered handover as unknown without retrying', async () => {
  const snapshot = await busy()
  const input = await snapshot()
  const cancel = new AbortController()
  const pending = rig.host.moveAccount({ ...input, signal: cancel.signal })
  await eventually(() => expect(rig.dispatch).toHaveBeenCalledTimes(2))
  cancel.abort()
  await pending
  expect((await rig.journal().reads.submission(input.operationId))?.dispatchState).toBe('unknown')
  await rig.host.wakeQueuedMessages.andDeliver(id)
  expect(rig.dispatch).toHaveBeenCalledTimes(2)
  expect(await rig.drafts()).toHaveLength(3)
})
it('stores a destination without continuing a turn completed during close', async () => {
  const snapshot = await busy(false)
  const input = await snapshot()
  rig.closeSession.mockImplementationOnce(async () => {
    await rig.journal().appendItem(
      { provider: 'codex', threadId, turnId: 'work', ordinal: 0 },
      {
        kind: 'turn',
        turnId: 'work',
        userItemId: input.turn!.userItemId,
        state: 'completed',
        outcome: 'success',
        completedAt: HOST_TEST_NOW + 1
      },
      { fence: 1, turnScope: AGENT_JOURNAL_THREAD_SCOPE }
    )
    return true
  })
  expect(await rig.host.moveAccount(input)).toEqual({ outcome: 'assigned' })
  expect(rig.dispatch).toHaveBeenCalledTimes(1)
})
it('does not assume a skipped close ended a writer', async () => {
  const snapshot = await busy()
  const { lifetime } = rig.host.collaboratorsForTests()
  vi.spyOn(lifetime, 'stopAgent').mockResolvedValueOnce(undefined)
  expect(await rig.host.moveAccount(await snapshot())).toEqual({ outcome: 'superseded' })
  expect(rig.host.agentRunning(id)).toBe(true)
  expect(rig.starts).toHaveBeenCalledTimes(1)
})
