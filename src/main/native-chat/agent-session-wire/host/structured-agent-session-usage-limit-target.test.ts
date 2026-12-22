import { join } from 'node:path'
import { expect, it } from 'vitest'
import { rig, setup } from './structured-agent-session-manual-account-move.test-fixture'
import {
  HOST_TEST_NOW as NOW,
  HOST_TEST_SESSION as id
} from './testing/structured-agent-session-host-test-data.test-fixture'
import { eventually } from './testing/structured-agent-session-queued-message-rig-provider.test-fixture'
import { appendUsageLimitedTurn } from './testing/structured-agent-session-usage-limited-turn.test-fixture'
import { reading } from '../recovery/structured-agent-session-usage-limit-account-hold.test-fixture'

it.each([0, 4, 5, 6, 7])(
  'continues once after the original reset or a changed target at check %i',
  async (changeAt) => {
    let clock = NOW
    let selected = 'a'
    await setup({
      now: () => clock,
      beforeAttach: (host, root) => {
        host.deps.launchAccountHome = async (_, purpose) => ({
          variable: 'CODEX_HOME',
          path: join(root, !changeAt && purpose === 'identity' ? 'a' : selected)
        })
      },
      usageLimitAutoContinue: {
        isEnabled: () => true,
        isWorkspaceAsleep: () => false,
        subscribe: () => () => {},
        accountWitness: () => selected,
        accountUsage: async () => ({
          scope: selected,
          account: {
            key: selected,
            read: () => ({
              ...reading({ usedPercent: 5, resetsAt: NOW + 9000000 }),
              updatedAt: clock
            }),
            refresh: () => true
          }
        })
      }
    })
    const { host, store } = rig
    await rig.settleAccepted(await rig.workingSend(), 'one')
    await store.setSessionTabVisibility(id, true)
    const resetsAt = NOW + (changeAt ? 3600000 : 60000)
    await appendUsageLimitedTurn(rig.journal(), { fence: 1, resetsAt, at: NOW + 1 })
    selected = 'c'
    if (!changeAt) {
      clock = resetsAt
    }
    let checks = 0
    host.usageLimitContinue['deps'].moveTarget = ({ record, cut, binding }) => {
      expect(record.sessionId).toBe(id)
      expect(cut.resetsAt).toBe(resetsAt)
      if (!changeAt) {
        return { kind: 'stay' }
      }
      return {
        kind: 'move',
        target: {
          accountId: selected,
          current: () => {
            if (++checks === changeAt) {
              selected = 'd'
            }
            return selected === binding.witness
          }
        }
      }
    }
    const pass = async () => {
      clock += 20000
      await host.usageLimitContinue.tick()
    }
    await eventually(async () => {
      await pass()
      expect(rig.dispatch).toHaveBeenCalledTimes(2)
    })
    expect(store.requireWritableRecord(id).launchedAccount?.accountId).toBe(changeAt ? 'd' : 'a')
    await rig.settleAccepted(rig.dispatch.mock.calls[1][0].clientMessageId, 'continued')
    await pass()
    await pass()
    expect(rig.dispatch).toHaveBeenCalledTimes(2)
  },
  15000
)
