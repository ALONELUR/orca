import { expect, it, vi } from 'vitest'
import { busy, rig } from './structured-agent-session-manual-account-move.test-fixture'
import {
  HOST_TEST_SESSION as id,
  hostTestOperationId
} from './testing/structured-agent-session-host-test-data.test-fixture'
import { QUEUED_RIG_CALLER } from './testing/structured-agent-session-queued-message-rig.test-fixture'
import { eventually } from './testing/structured-agent-session-queued-message-rig-provider.test-fixture'

it.each([undefined, 'work'])('Stop for %s wins while closing', async (turnId) => {
  const input = await (await busy())()
  const closing = Promise.withResolvers<void>()
  const finish = Promise.withResolvers<boolean>()
  rig.closeSession.mockImplementationOnce(() => {
    closing.resolve()
    return finish.promise
  })
  const move = rig.host.moveAccount(input)
  await closing.promise
  const fields = turnId ? { turnId } : {}
  const stop = rig.host.cancel(QUEUED_RIG_CALLER, {
    ...fields,
    envelope: rig.envelope(fields, 'agentSession.cancel', hostTestOperationId())
  })
  finish.resolve(true)
  await stop
  expect((await move).outcome).toBe('interrupted-without-resume')
  expect(rig.starts).toHaveBeenCalledTimes(1)
  expect(await rig.queuePause()).toEqual({ reason: 'restarted' })
})

it.each(['deadline', 'revoked', 'selection', 'read', 'write'])(
  'keeps all cards together after %s',
  async (fault) => {
    const input = await (await busy())()
    const journal = rig.journal()
    const cancel = new AbortController()
    let current = true
    const late = fault === 'deadline' || fault === 'revoked'
    const move = rig.host.moveAccount({ ...input, signal: cancel.signal, current: () => current })
    await eventually(() => expect(rig.dispatch).toHaveBeenCalledTimes(2))
    if (fault === 'read') {
      vi.spyOn(journal.queuedMessages, 'pauses').mockRejectedValueOnce(new Error('read'))
    } else if (fault === 'write') {
      const write = journal.write.bind(journal)
      vi.spyOn(journal, 'write').mockImplementation(async (op, prepare) => {
        if (op.kind === 'queue-resume') {
          throw new Error('write')
        }
        return write(op, prepare)
      })
    } else if (fault === 'selection') {
      current = false
    } else {
      if (fault === 'revoked') {
        cancel.abort()
      }
      expect((await move).outcome).toBe('interrupted-unconfirmed')
      expect((await journal.reads.submission(input.operationId))?.dispatchState).toBe('unknown')
    }
    await rig.settleAccepted(input.operationId, 'continued')
    const result = await move
    if (!late) {
      expect(result.outcome).toBe('continued')
    }
    await rig.host.wakeQueuedMessages.andDeliver(id)
    expect(rig.dispatch).toHaveBeenCalledTimes(2)
    expect((await journal.queuedMessages.pauses())[0]?.messageIds).toEqual(
      input.queue!.cards.map((c) => c.messageId)
    )
  },
  15000
)
