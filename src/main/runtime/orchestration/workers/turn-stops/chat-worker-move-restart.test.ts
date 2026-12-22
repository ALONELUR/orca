import { agentJournalSubmissionKey } from '../../../../../shared/agent-session/journal/agent-session-journal-item-key'
import { AGENT_JOURNAL_THREAD_SCOPE } from '../../../../../shared/agent-session/journal/agent-session-journal-types'
import { join } from 'node:path'
import * as runtime from '../../../agent-session/records/agent-session-runtime-attribution'
import { continueStructuredAgentSessionsAtLaunch } from '../../../agent-session/lifecycle/structured-agent-session-launch-continuation'
import { workerRestartChats } from './interrupted-chat-worker'
import { beforeEach, expect, it, vi } from 'vitest'
import { OrchestrationDb } from '../../db/orchestration-db'
import { worker } from './chat-worker-move.test-fixture'
import { rig } from '../../../../native-chat/agent-session-wire/host/structured-agent-session-manual-account-move.test-fixture'
import {
  HOST_TEST_SESSION as id,
  HOST_TEST_NOW,
  HOST_TEST_THREAD,
  hostTestOperationId
} from '../../../../native-chat/agent-session-wire/host/testing/structured-agent-session-host-test-data.test-fixture'
import { eventually } from '../../../../native-chat/agent-session-wire/host/testing/structured-agent-session-queued-message-rig-provider.test-fixture'
import { QUEUED_RIG_CALLER } from '../../../../native-chat/agent-session-wire/host/testing/structured-agent-session-queued-message-rig.test-fixture'
import { reportWorkerStopsAcrossRestart } from './restart-worker-stop-report'
import { reportChatWorkerExit } from './chat-worker-provider-death'

let incarnation = 0
function nextRuntime() {
  vi.spyOn(runtime, 'agentSessionRuntimeIncarnation').mockReturnValue(`runtime-${++incarnation}`)
}
beforeEach(nextRuntime)

async function restart(w: Awaited<ReturnType<typeof worker>>) {
  rig.host.stopDelivery()
  nextRuntime()
  await rig.crashRestartHostFromDisk()
  const { host, store } = rig
  const launch = await continueStructuredAgentSessionsAtLaunch({
    restartResume: host.restartResume,
    store,
    startedAt: HOST_TEST_NOW,
    previousRunStartedAt: async () => 1,
    resumeWorkOnRestart: () => true
  })
  await reportWorkerStopsAcrossRestart({
    db: w.db,
    reportDeps: w.deps,
    reportRestingPane: async () => {},
    reportUnconfirmedStart: async () => {},
    chats: workerRestartChats(host, launch.automatic, launch.cutByLastRun)
  })
  return launch.cutByLastRun.has(id)
}

it.each([
  'gap',
  'quit',
  'update',
  'paired gap',
  'paired quit',
  'paired update',
  'paired unanswered',
  'paired failed start',
  'unanswered',
  'accepted',
  'personal Stop',
  'prompt Cancel'
])('recovers a stopped turn once across restarts after %s', async (scenario) => {
  const paired = scenario.startsWith('paired')
  const phase = scenario.replace('paired ', '')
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
  if (phase === 'failed start') {
    rig.failNextStart(new Error('failed start'))
    await move()
  } else if (phase === 'personal Stop') {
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
    expect(await restart(w)).toBe(true)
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
    expect(await restart(w)).toBe(false)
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
    expect(first[0]).toContain(
      phase === 'failed start' ? 'could not resume' : 'has not seen it continue'
    )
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

it('relays a second interrupted turn once even if the paired worker still looks at rest', async () => {
  const w = await worker({ paired: true })
  const first = rig.host.moveAccount(w.input)
  await eventually(() => expect(rig.dispatch).toHaveBeenCalledTimes(2))
  await rig.settleRejected(w.input.operationId, 'rejected')
  await first
  const relay = () =>
    w.db.listFederationRelay({ dispatchId: w.dispatch.id, direction: 'to_home', afterSequence: 0 })
  expect(relay()).toHaveLength(1)
  const fence = rig.store.requireWritableRecord(id).lease.runtimeFence
  const send = await rig.workingSend({ fence })
  await rig.settleAccepted(send, 'next')
  await rig.journal().appendItem(
    { provider: 'codex', threadId: HOST_TEST_THREAD, turnId: 'next', ordinal: 0 },
    {
      kind: 'turn',
      turnId: 'next',
      startedAt: HOST_TEST_NOW,
      userItemId: agentJournalSubmissionKey(send),
      state: 'running'
    },
    { fence, turnScope: AGENT_JOURNAL_THREAD_SCOPE }
  )
  const next = await w.snapshot()
  next.accountId = 'a'
  next.facts.selectedId = 'a'
  next.facts.availability = new Map([
    ['a', 'available'],
    ['b', 'available']
  ])
  const controller = new AbortController()
  const second = rig.host.moveAccount({
    ...next,
    beginChatWorkerMove: w.input.beginChatWorkerMove,
    hasActiveWorkerDispatch: w.input.hasActiveWorkerDispatch,
    signal: controller.signal
  })
  await eventually(() => expect(rig.dispatch).toHaveBeenCalledTimes(4))
  controller.abort()
  expect((await second).outcome).toBe('interrupted-unconfirmed')
  expect(await restart(w)).toBe(true)
  expect(relay()).toHaveLength(2)
  await restart(w)
  expect(relay()).toHaveLength(2)
})
