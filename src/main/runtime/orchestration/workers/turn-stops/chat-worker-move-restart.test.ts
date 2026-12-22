import { join } from 'node:path'
import { expect, it, vi } from 'vitest'
import { OrchestrationDb } from '../../db/orchestration-db'
import { worker } from './chat-worker-move.test-fixture'
import { rig } from '../../../../native-chat/agent-session-wire/host/structured-agent-session-manual-account-move.test-fixture'
import {
  HOST_TEST_SESSION as id,
  HOST_TEST_NOW,
  hostTestOperationId
} from '../../../../native-chat/agent-session-wire/host/testing/structured-agent-session-host-test-data.test-fixture'
import { eventually } from '../../../../native-chat/agent-session-wire/host/testing/structured-agent-session-queued-message-rig-provider.test-fixture'
import { QUEUED_RIG_CALLER } from '../../../../native-chat/agent-session-wire/host/testing/structured-agent-session-queued-message-rig.test-fixture'
import { reportWorkerStopsAcrossRestart } from './restart-worker-stop-report'
import { reportChatWorkerExit } from './chat-worker-provider-death'

async function restart(w: Awaited<ReturnType<typeof worker>>) {
  const held = rig.store.listHeldSessionIds()
  rig.host.stopDelivery()
  await rig.crashRestartHostFromDisk()
  const { host } = rig
  await host.restartResume.adoptCrashCuts(
    held.map((sessionId) => ({ sessionId, crashedRuntime: 'old' })),
    HOST_TEST_NOW
  )
  await reportWorkerStopsAcrossRestart({
    db: w.db,
    reportDeps: w.deps,
    reportRestingPane: async () => {},
    reportUnconfirmedStart: async () => {},
    chats: {
      cutByLastRun: new Set(held),
      lineageRoot: (x) => x,
      open: (x) => host.revealSession(x).catch(() => null),
      lastOutput: () => undefined,
      offeredCuts: host.restartResume.offeredCuts,
      cutOf: host.restartResume.cutOf,
      stoppedTurn: host.restartResume.stoppedTurn
    }
  })
}

it.each([
  'gap',
  'quit',
  'update',
  'paired gap',
  'unanswered',
  'accepted',
  'personal Stop',
  'prompt Cancel'
])('recovers a stopped turn once across restarts after %s', async (phase) => {
  const paired = phase === 'paired gap'
  const w = await worker({ paired, prompt: phase === 'prompt Cancel' })
  const old = rig.host
  const controller = new AbortController()
  const move = () => old.moveAccount({ ...w.input, signal: controller.signal })
  const cancel = () => {
    const fields =
      phase === 'prompt Cancel'
        ? { prompt: { itemId: w.input.turn!.promptIds[0], expectedRevision: 1 } }
        : { turnId: 'work' }
    return old.cancel(QUEUED_RIG_CALLER, {
      ...fields,
      envelope: rig.envelope(fields, 'agentSession.cancel', hostTestOperationId())
    })
  }
  if (phase === 'personal Stop') {
    expect((await cancel()).ok).toBe(true)
    await restart(w)
  } else if (phase === 'prompt Cancel') {
    const gate = Promise.withResolvers<boolean>()
    const closing = Promise.withResolvers<void>()
    rig.closeSession.mockImplementationOnce(() => {
      closing.resolve()
      return gate.promise
    })
    const pending = move()
    await closing.promise
    const stopped = cancel()
    gate.resolve(true)
    await Promise.all([pending, stopped])
    expect(w.mail()).toEqual([])
    await restart(w)
  } else if (phase === 'accepted' || phase === 'unanswered') {
    const pending = move()
    await eventually(() => expect(rig.dispatch).toHaveBeenCalledTimes(2))
    if (phase === 'accepted') {
      await rig.settleAccepted(w.input.operationId, 'continued')
    } else {
      controller.abort()
    }
    expect((await pending).outcome).toBe(
      phase === 'accepted' ? 'continued' : 'interrupted-unconfirmed'
    )
    expect(w.mail()).toEqual([])
    await restart(w)
  } else {
    const entered = Promise.withResolvers<void>()
    const gate = Promise.withResolvers<void>()
    vi.spyOn(old, 'send').mockImplementationOnce(async () => {
      entered.resolve()
      await gate.promise
      throw new Error('crash')
    })
    const pending = move()
    await entered.promise
    if (phase === 'quit' || phase === 'update') {
      await old.flushAllStreamedEvents({ trigger: phase })
    }
    await restart(w)
    controller.abort()
    gate.resolve()
    await pending
  }
  const mail = () =>
    paired
      ? w.db
          .listFederationRelay({
            dispatchId: w.dispatch.id,
            direction: 'to_home',
            afterSequence: 0
          })
          .map((row) => row.payload)
      : w.mail().map((row) => row.body)
  const first = mail()
  if (phase === 'accepted' || phase === 'personal Stop') {
    expect(first).toEqual([])
  } else {
    expect(first).toHaveLength(1)
    expect(first[0]).toContain('has not seen it continue')
  }
  await restart(w)
  expect(mail()).toEqual(first)
  if (paired) {
    expect(w.db.getRemoteDispatchAttachment(w.dispatch.id)?.state).toBe('ready')
  } else {
    expect(w.db.getDispatchContextById(w.dispatch.id)?.status).toBe('dispatched')
  }
})

it('does not mail a stored loss again after reopening the database', async () => {
  const w = await worker({ durable: true })
  vi.spyOn(rig.host, 'send').mockRejectedValueOnce(new Error('before admission'))
  await rig.host.moveAccount(w.input)
  const mail = w.mail()
  expect(mail).toHaveLength(1)
  w.db.close()
  const reopened = new OrchestrationDb(join(rig.root, 'worker.db'))
  try {
    const dispatch = reopened.getDispatchContextById(w.dispatch.id)!
    reportChatWorkerExit(
      reopened,
      { kind: 'local', dispatch },
      w.handle,
      { sessionId: id, fence: 1, reason: 'interrupted' },
      { ...w.deps, getDb: () => reopened }
    )
    expect(reopened.getUnreadRunMailbox(dispatch.run_id, 20, ['escalation'])).toEqual(mail)
  } finally {
    reopened.close()
  }
})
