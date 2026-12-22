import type { StructuredAgentSessionHost as Host } from './structured-agent-session-host'
import type { AccountMove, Result } from './structured-agent-session-account-move-transition'
import { isDeepStrictEqual as same } from 'node:util'
import type { AgentSessionJournal as Journal } from '../../agent-session-journal/journal-store'
import { liftStructuredQueueRestartHold } from '../delivery/structured-agent-session-queued-pause'
import { readAgentJournalTurn } from '../../../../shared/agent-session/lifecycle/records/agent-session-turn-record'
import { isRootAgentJournalItem } from '../../../../shared/agent-session/journal/agent-session-journal-producer'

export async function withdrawMoveCard(journal: Journal, id: string) {
  const queue = journal.queuedMessages
  return (await queue.get(id))?.state === 'waiting' && (await queue.withdraw([id])).length === 1
}

export type MoveTurn = { itemId: string; turnId: string; userItemId: string }

export async function moveTurnState(journal: Journal, turn: MoveTurn, fence: number) {
  const snapshot = await journal.reads.generation({ itemIds: [turn.itemId] })
  const item = snapshot.items.find((i) => i.itemId === turn.itemId)
  const body = readAgentJournalTurn(item?.body)
  if (
    !item ||
    !isRootAgentJournalItem(item) ||
    !body ||
    body.turnId !== turn.turnId ||
    !turn.userItemId ||
    body.userItemId !== turn.userItemId ||
    new Map(snapshot.itemFences).get(turn.itemId) !== fence ||
    (await journal.reads.input({ kind: 'newest-turn' })).turn?.turnId !== turn.turnId ||
    (await journal.stopMarks.personStopDecides(turn.turnId))
  ) {
    return
  }
  return body.outcome ?? body.state
}

export async function captureMoveQueue(journal: Journal) {
  const queue = journal.queuedMessages
  const read = async () => ({
    epoch: journal.cursor().epoch,
    cards: await queue.list(),
    count: (await journal.reads.input({ kind: 'input-count' })).count,
    pending: (await journal.reads.input({ kind: 'unsettled-submissions' })).submissions.length,
    pauses: await queue.pauses(),
    floor: journal.reopenFloor()
  })
  const before = await read()
  const ids = before.cards
    .filter((c) => c.state === 'waiting' && c.holdReason === null)
    .map((c) => c.messageId)
  const blocked = ids.length > 0 && (before.pauses.length > 0 || before.floor !== null)
  let expected = before
  const unchanged = async () => same(await read(), expected)
  return {
    blocked,
    pending: before.pending,
    unchanged,
    async hold(fence: number) {
      if (!(await unchanged())) {
        return false
      }
      if (!ids.length) {
        return true
      }
      await journal.markQueueReopen(fence, 'restart')
      expected = await read()
      const [pause] = expected.pauses
      return (
        same({ ...expected, pauses: before.pauses, floor: before.floor }, before) &&
        expected.pauses.length === 1 &&
        pause.reason === 'restarted' &&
        pause.since?.epoch === before.epoch &&
        ids.every((id) => pause.messageIds?.includes(id))
      )
    },
    async release(fence: number, current: () => boolean) {
      if (expected === before || journal.cursor().epoch !== before.epoch) {
        return
      }
      const pauses = await queue.pauses()
      if (
        pauses.length === 1 &&
        pauses[0].reason === 'restarted' &&
        same(pauses[0].since, expected.pauses[0].since) &&
        same(journal.reopenFloor(), expected.floor) &&
        pauses[0].messageIds?.every((id) => expected.pauses[0].messageIds?.includes(id)) &&
        current()
      ) {
        await liftStructuredQueueRestartHold(journal, fence)
      }
    }
  }
}

export async function checkMoveWork(
  host: Host,
  journal: Journal,
  input: AccountMove
): Promise<Result | Awaited<ReturnType<typeof captureMoveQueue>>> {
  const { record, turn } = input
  const work = await host.currentWork(record.sessionId)
  if (
    !work ||
    work.hasActionablePrompt() ||
    work.working() !== !!turn ||
    work.activeTurn()?.item.itemId !== turn?.itemId ||
    (await journal.stopMarks.personStopDecides(turn?.turnId ?? null))
  ) {
    return { outcome: 'refused' }
  }
  const queue = await captureMoveQueue(journal)
  if (queue.pending) {
    return { outcome: 'refused' }
  }
  if (turn && queue.blocked) {
    return { outcome: 'refused', reason: 'queue-paused' }
  }
  if (turn && (await moveTurnState(journal, turn, record.lease.runtimeFence)) !== 'running') {
    return { outcome: 'superseded' }
  }
  return queue
}
