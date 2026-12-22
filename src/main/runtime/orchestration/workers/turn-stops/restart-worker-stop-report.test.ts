import { expect, it, onTestFinished, vi } from 'vitest'
import { formatOrcaSessionAddress } from '../../../../../shared/agent-session/identity/orca-session-address'
import { testOrcaSessionId } from '../../../../../shared/agent-session/identity/orca-session-address-test-fixture'
import { OrchestrationDb } from '../../db/orchestration-db'
import { createRootDispatch } from '../../db/root-dispatch-test-fixture'
import { writeWorkerPresence } from '../../db/worker-presence/worker-presence-store'
import {
  reportWorkerStopsAcrossRestart,
  type RestartWorkerStopReportDeps
} from './restart-worker-stop-report'

function interruptedWorkers(count: number) {
  const db = new OrchestrationDb(':memory:')
  onTestFinished(() => db.close())
  const run = db.createRun({
    objective: 'recover work',
    coordinatorHandle: 'term_c',
    coordinatorPaneKey: 'tab_c:11111111-1111-4111-8111-111111111111'
  })
  const task = () => db.createTask({ spec: 'work', runId: run.id }).id
  const cutByLastRun = new Set<string>()
  for (let i = 0; i < count; i++) {
    const id = testOrcaSessionId(`7a1c3e55-2b8d-4f90-9c16-${String(i).padStart(12, '0')}`)
    cutByLastRun.add(id)
    createRootDispatch(db, task(), formatOrcaSessionAddress(id))
  }
  const deps: RestartWorkerStopReportDeps = {
    db,
    reportDeps: { getDb: () => db, notify: () => {}, isWaitingForMail: () => false },
    reportRestingPane: async () => {},
    reportUnconfirmedStart: async () => {},
    chats: {
      cutByLastRun,
      lineageRoot: (id) => id,
      open: async () => {},
      lastOutput: () => undefined,
      offeredCuts: async () => new Map(),
      cutOf: async (id) => ({ cause: 'crash', turnId: id })
    }
  }
  return { db, task, deps, mail: () => db.getUnreadRunMailbox(run.id, 20, ['escalation']) }
}

it('reports other local cuts while four chat opens are blocked', async () => {
  const { deps, mail } = interruptedWorkers(8)
  const gate = Promise.withResolvers<void>()
  let started = 0
  deps.chats!.open = async () => {
    if (++started <= 4) {
      await gate.promise
    }
  }
  const pass = reportWorkerStopsAcrossRestart(deps)
  try {
    await vi.waitFor(() => expect(mail()).toHaveLength(4))
  } finally {
    gate.resolve()
    await pass
  }
  expect(mail()).toHaveLength(8)
})

it('keeps earlier chat and pane visits when a later database read fails', async () => {
  const { db, task, deps, mail } = interruptedWorkers(2)
  const pane = 'tab_worker:22222222-2222-4222-8222-222222222222'
  const terminal = createRootDispatch(db, task(), 'term_worker', pane)
  writeWorkerPresence(db, terminal.id, {
    presence: 'resting',
    generation: 1,
    fence: 'rest',
    report: JSON.stringify({ from: 'term_worker', reason: 'finished', legacyStopKey: 'rest' }),
    reportedGeneration: null,
    reportedMailCount: null
  })
  const panes: string[] = []
  deps.reportRestingPane = async (key) => {
    panes.push(key)
  }
  deps.armBackgroundWait = () => {
    throw new Error('database is locked')
  }
  await expect(reportWorkerStopsAcrossRestart(deps)).rejects.toThrow('database is locked')
  await vi.waitFor(() => expect(mail()).toHaveLength(2))
  expect(panes).toEqual([pane])
})
