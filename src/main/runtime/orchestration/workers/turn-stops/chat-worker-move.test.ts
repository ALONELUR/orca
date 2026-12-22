import { join } from 'node:path'
import { afterEach, expect, it, vi } from 'vitest'
import { OrchestrationDb } from '../../db/orchestration-db'
import { readWorkerPresence } from '../../db/worker-presence/worker-presence-store'
import {
  mintStructuredWorkerHandle,
  mintStructuredWorkerPaneKey,
  structuredWorkerIdentities,
  structuredWorkerProcessIncarnation
} from '../../terminal-authority/structured-sessions/structured-worker-identity'
import {
  ask,
  busy,
  rig,
  setup
} from '../../../../native-chat/agent-session-wire/host/structured-agent-session-manual-account-move.test-fixture'
import {
  HOST_TEST_SESSION as id,
  HOST_TEST_LOCATION,
  HOST_TEST_NOW,
  hostTestOperationId
} from '../../../../native-chat/agent-session-wire/host/testing/structured-agent-session-host-test-data.test-fixture'
import { eventually } from '../../../../native-chat/agent-session-wire/host/testing/structured-agent-session-queued-message-rig-provider.test-fixture'
import { QUEUED_RIG_CALLER } from '../../../../native-chat/agent-session-wire/host/testing/structured-agent-session-queued-message-rig.test-fixture'
import type {
  AccountMove,
  WorkerMove
} from '../../../../native-chat/agent-session-wire/host/structured-agent-session-account-move-transition'
import { ChatWorkerMoves } from './chat-worker-move'
import { escalateChatWorkerError } from './chat-worker-error-escalation'
import { reportChatWorkerExit, reportChatWorkerProviderDeath } from './chat-worker-provider-death'
import { observeChatWorkerWorking } from './chat-worker-turn-stops'

const handle = mintStructuredWorkerHandle()
let database: OrchestrationDb | undefined
afterEach(() => {
  structuredWorkerIdentities.forget(handle)
  database?.close()
})

async function worker(resting = false, prompt = false, durable = false) {
  const snapshot = resting ? await setup() : await busy(false)
  if (prompt) {
    await ask('question', (await snapshot()).turn!.itemId)
  }
  const input = await snapshot()
  const db = new OrchestrationDb(durable ? join(rig.root, 'worker.db') : ':memory:')
  database = db
  const run = db.createRun({
    objective: 'collect a report',
    coordinatorHandle: 'term_coordinator',
    coordinatorPaneKey: 'tab_coordinator:11111111-1111-4111-8111-111111111111'
  })
  const task = db.createTask({ spec: 'inspect a file', runId: run.id })
  const { dispatch } = db.createStartingWorkerDispatch({
    creator: { kind: 'system' },
    maxDepth: 10,
    taskId: task.id,
    startOptions: {}
  })
  const identity = structuredWorkerIdentities.register({
    handle,
    sessionId: id,
    agent: 'codex',
    paneKey: mintStructuredWorkerPaneKey(id),
    processIncarnation: structuredWorkerProcessIncarnation(id),
    hostScope: { kind: 'local', hostId: 'local' },
    worktreeId: HOST_TEST_LOCATION.workspaceId
  })
  db.prepareStartingWorkerAuthority({
    dispatchId: dispatch.id,
    handle,
    paneKey: identity.paneKey,
    processIncarnation: identity.processIncarnation,
    hostScope: JSON.stringify(identity.hostScope),
    worktreeId: identity.worktreeId,
    terminalOwnership: 'created',
    effects: [],
    setupState: 'not_applicable'
  })
  db.markWorkerDispatchReady(dispatch.id)
  const deps = { getDb: () => db, notify: vi.fn(), isWaitingForMail: () => false }
  observeChatWorkerWorking(id, deps)
  const moves = new ChatWorkerMoves()
  const bot = vi.fn()
  const escalations: Promise<void>[] = []
  rig.host.deps.onRequestFailure = (failure) =>
    moves.forward(
      failure,
      (request) => escalations.push(escalateChatWorkerError(request, deps)),
      bot
    )
  rig.host.deps.onIdleProviderDeath = (death) => reportChatWorkerProviderDeath(death, deps)
  let guard: WorkerMove | null
  input.hasActiveWorkerDispatch = () => true
  input.beginChatWorkerMove = (move: AccountMove) => {
    guard = moves.begin(move, deps)
    return guard
  }
  const mail = () => db.getUnreadRunMailbox(run.id, 20, ['escalation'])
  const reassign = () =>
    db.db
      .prepare('UPDATE dispatch_contexts SET assignee_handle = ? WHERE id = ?')
      .run(mintStructuredWorkerHandle(), dispatch.id)
  return { input, db, dispatch, mail, bot, escalations, deps, reassign, guard: () => guard! }
}

it.each(['before admission', 'failed start'])(
  'reports an interrupted worker once after %s',
  async (fault) => {
    const w = await worker()
    if (fault === 'failed start') {
      rig.failNextStart(new Error('could not start'))
    } else {
      vi.spyOn(rig.host, 'send').mockRejectedValueOnce(new Error('before admission'))
    }
    const result = await rig.host.moveAccount(w.input)
    expect(result).toMatchObject({ outcome: 'interrupted-without-resume', exitProven: true })
    await Promise.all(w.escalations)
    expect(w.mail()).toHaveLength(1)
    expect(w.mail()[0].body).toContain('could not resume after switching accounts')
    w.guard().finish(result, 'lost')
    expect(w.mail()).toHaveLength(1)
    expect(readWorkerPresence(w.db, w.dispatch.id)).toMatchObject({
      presence: 'gone',
      fence: `${id}:1`
    })
    expect(w.db.getDispatchContextById(w.dispatch.id)?.status).toBe('dispatched')
    if (fault === 'failed start') {
      expect(w.bot).toHaveBeenCalledTimes(1)
      expect(w.bot.mock.calls[0][0]).not.toHaveProperty('clientMessageId')
    }
  }
)

it.each(['success', 'late acceptance', 'refusal'])(
  'keeps the dispatch through %s',
  async (outcome) => {
    const w = await worker()
    const controller = new AbortController()
    const pending = rig.host.moveAccount({ ...w.input, signal: controller.signal })
    await eventually(() => expect(rig.dispatch).toHaveBeenCalledTimes(2))
    if (outcome === 'refusal') {
      await rig.settleRejected(w.input.operationId, 'rejected')
      await pending
      await Promise.all(w.escalations)
      expect(w.bot).toHaveBeenCalledTimes(1)
      expect(w.mail()).toHaveLength(1)
      expect(w.mail()[0].body).not.toContain('could not resume after switching accounts')
      return
    }
    if (outcome === 'late acceptance') {
      controller.abort()
      expect((await pending).outcome).toBe('interrupted-unconfirmed')
      expect(w.mail()).toEqual([])
    }
    await rig.settleAccepted(w.input.operationId, 'continued')
    if (outcome === 'success') {
      expect((await pending).outcome).toBe('continued')
    }
    expect(w.mail()).toEqual([])
    const child = rig.host.collaboratorsForTests().sessions.get(id)!.child!
    await rig.host.handleAdapterEvent({
      type: 'ended',
      sessionId: id,
      cause: 'unexpected-exit',
      reason: 'provider exited',
      fence: child.fence,
      acquisitionGeneration: child.generation!,
      observedAt: HOST_TEST_NOW
    })
    await Promise.all(w.escalations)
    expect(w.mail()).toHaveLength(1)
  }
)

it.each(['Stop', 'Cancel', 'reassignment', 'generation'])(
  'leaves work alone after %s while closing',
  async (change) => {
    const w = await worker(false, change === 'Cancel')
    const closing = Promise.withResolvers<void>()
    const finish = Promise.withResolvers<boolean>()
    rig.closeSession.mockImplementationOnce(() => {
      closing.resolve()
      return finish.promise
    })
    const pending = rig.host.moveAccount(w.input)
    await closing.promise
    const fields =
      change === 'Cancel'
        ? { prompt: { itemId: w.input.turn!.promptIds[0], expectedRevision: 1 } }
        : { turnId: 'work' }
    const stopped =
      change === 'Stop' || change === 'Cancel'
        ? rig.host.cancel(QUEUED_RIG_CALLER, {
            ...fields,
            envelope: rig.envelope(fields, 'agentSession.cancel', hostTestOperationId())
          })
        : undefined
    if (change === 'reassignment') {
      w.reassign()
    }
    if (change === 'generation') {
      observeChatWorkerWorking(id, w.deps)
    }
    finish.resolve(true)
    if (stopped) {
      expect((await stopped).ok).toBe(true)
    }
    if (change === 'Cancel') {
      expect((await rig.journal().stopMarks.latest())?.event.reason).toBe('host-stop')
    }
    expect((await pending).outcome).toBe('interrupted-without-resume')
    expect(rig.starts).toHaveBeenCalledTimes(1)
    expect(w.mail()).toEqual([])
  }
)

it('keeps a resting worker quiet', async () => {
  const w = await worker(true)
  expect((await rig.host.moveAccount(w.input)).outcome).toBe('assigned')
  expect(w.mail()).toEqual([])
})

it('does not continue a reassigned worker during launch', async () => {
  const w = await worker()
  const release = rig.holdNextStart()
  const pending = rig.host.moveAccount(w.input)
  await eventually(() => expect(rig.starts).toHaveBeenCalledTimes(2))
  w.reassign()
  release()
  expect((await pending).outcome).toBe('interrupted-without-resume')
  expect(rig.dispatch).toHaveBeenCalledTimes(1)
  expect(w.mail()).toEqual([])
})

it('keeps a worker running if its coordinator stops the dispatch before the lane opens', async () => {
  const w = await worker()
  const gate = Promise.withResolvers<void>()
  void rig.host.serialize(id, () => gate.promise)
  const pending = rig.host.moveAccount(w.input)
  w.db.beginWorkerStop(w.dispatch.id, 'test-runtime')
  gate.resolve()
  expect((await pending).outcome).toBe('refused')
  expect(rig.host.agentRunning(id)).toBe(true)
  expect(w.mail()).toEqual([])
})

it('leaves an ambiguous host stop silent across a crash before Continue', async () => {
  const w = await worker()
  const old = rig.host
  const send = old.send
  const entered = Promise.withResolvers<void>()
  const gate = Promise.withResolvers<void>()
  vi.spyOn(old, 'send').mockImplementationOnce(async (...args) => {
    entered.resolve()
    await gate.promise
    return send(...args)
  })
  const controller = new AbortController()
  const pending = old.moveAccount({ ...w.input, signal: controller.signal })
  await entered.promise
  expect((await rig.journal().stopMarks.latest())?.event.reason).toBe('host-stop')
  old.stopDelivery()
  await rig.crashRestartHostFromDisk()
  controller.abort()
  gate.resolve()
  await pending
  expect(rig.starts).toHaveBeenCalledTimes(1)
  expect(w.mail()).toEqual([])
  expect(w.db.getDispatchContextById(w.dispatch.id)?.status).toBe('dispatched')
})

it('does not mail a stored loss again after reopening the database', async () => {
  const w = await worker(false, false, true)
  try {
    vi.spyOn(rig.host, 'send').mockRejectedValueOnce(new Error('before admission'))
    await rig.host.moveAccount(w.input)
    const mail = w.mail()
    expect(mail).toHaveLength(1)
    w.db.close()
    const reopened = new OrchestrationDb(join(rig.root, 'worker.db'))
    database = reopened
    const dispatch = reopened.getDispatchContextById(w.dispatch.id)!
    reportChatWorkerExit(
      reopened,
      { kind: 'local', dispatch },
      handle,
      { sessionId: id, fence: 1, reason: 'interrupted' },
      { ...w.deps, getDb: () => reopened }
    )
    expect(reopened.getUnreadRunMailbox(dispatch.run_id, 20, ['escalation'])).toEqual(mail)
  } finally {
    database?.close()
    database = undefined
  }
})
