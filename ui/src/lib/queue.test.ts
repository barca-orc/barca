import { describe, expect, it } from 'vitest'
import type { QueueEntry, QueueView } from './types'
import { startsLabel,
  queueMatters,
  QUEUE_POLL_BUSY_MS,
  QUEUE_POLL_IDLE_MS,
  healthQueueLabel,
  queueControl,
  queuePollInterval,
  queueRows,
  queueStatus,
  queueStatusLabel,
  queueSummary,
  waitLabel,
  queueState,
  queueStateLabel,
  queuedLabel,
  sharedCapacityLabel,
  waitingRows,
  admissionLabel,
} from './queue'

function entry(run_id: string, over: Partial<QueueEntry> = {}): QueueEntry {
  return {
    control: { cancellable: true, owner: 'this server', reason: null },
    run_id,
    status: 'pending',
    position: 1,
    command: 'get',
    target: null, target_line: over.target ?? 'all assets',
    triggered_by: 'api',
    schedule_id: null,
    queued_at: '2026-10-22T10:00:00Z',
    started_at: null,
    estimated_start_at: null,
    wait_seconds: null,
    waiting_for: null,
    queue: null,
    ...over,
  }
}

function view(over: Partial<QueueView> = {}): QueueView {
  return { slots: '0 of 4 running', paused: false, paused_at: null, draining: false, max_runs: 4, running: [], queued: [], capacity: null, ...over }
}

describe('shared capacity', () => {
  const capacity = {
    total: 4,
    source: '--capacity',
    admission: 'requested_first',
    scheduled_max_wait_seconds: 120,
    scheduled_share: 0.25,
    scheduled_share_used: null,
    in_use: 3,
    first_headroom: 0,
    runs: [{ run_id: 'r1', weight: 3 }],
    waiting: [
      { run_id: 'r2', node: 'p.py:big', weight: 3, waiting_seconds: 12.4, origin: 'requested' as const, waiting_for: 'weight' as const },
      { run_id: 'r3', node: 'p.py:sync', weight: 1, waiting_seconds: 30, origin: 'scheduled' as const, waiting_for: 'turn' as const },
    ],
  }
  it('says nothing without one', () => {
    expect(sharedCapacityLabel(null)).toBeNull()
    expect(waitingRows(null)).toEqual([])
  })
  it('shows the weight in use and the steps waiting, in order', () => {
    expect(sharedCapacityLabel(capacity)).toBe('weight 3 of 4 in use · 2 steps waiting')
    expect(sharedCapacityLabel({ ...capacity, waiting: [] })).toBe('weight 3 of 4 in use')
    expect(waitingRows(capacity)).toEqual([
      { position: '#1', node: 'p.py:big', runId: 'r2', weight: 3, waited: '12s', origin: 'requested', href: expect.stringContaining('r2') },
      { position: '#2', node: 'p.py:sync', runId: 'r3', weight: 1, waited: '30s', origin: 'scheduled', href: expect.stringContaining('r3') },
    ])
  })
  it('says the order of the line', () => {
    expect(admissionLabel(capacity)).toBe('requested runs first; a scheduled step waits at most 120s')
    expect(admissionLabel({ ...capacity, admission: 'first_come', scheduled_max_wait_seconds: null })).toBe('first come, first served')
    // A headroom for runs queued first (`[server] first_headroom`) explains weight above the capacity.
    expect(admissionLabel({ ...capacity, first_headroom: 1 })).toBe('requested runs first; a scheduled step waits at most 120s; steps of runs queued first may take 1 above it')
    expect(sharedCapacityLabel({ ...capacity, in_use: 5, first_headroom: 1, waiting: [] })).toBe('weight 5 of 4 in use')
    expect(waitingRows({ ...capacity, waiting: [{ run_id: 'r4', node: 'p.py:check', weight: 1, waiting_seconds: 1, origin: 'first', waiting_for: 'weight' }] }).map(row => row.origin)).toEqual(['first'])
  })
})

const iso = (value: string | null) => value ?? '–'

describe('queueState', () => {
  it('is open, paused with its time, or draining', () => {
    expect(queueState(view())).toEqual({ kind: 'open' })
    expect(queueState(view({ paused: true, paused_at: '2026-10-22T09:00:00Z' })))
      .toEqual({ kind: 'paused', since: '2026-10-22T09:00:00Z' })
  })
  it('draining wins over paused', () => {
    expect(queueState(view({ paused: true, draining: true }))).toEqual({ kind: 'draining' })
  })
})

describe('queueStateLabel', () => {
  it('says nothing while open', () => {
    expect(queueStateLabel({ kind: 'open' }, iso)).toBeNull()
  })
  it('names when it was paused', () => {
    expect(queueStateLabel({ kind: 'paused', since: '2026-10-22T09:00:00Z' }, iso)).toBe('paused since 2026-10-22T09:00:00Z')
    expect(queueStateLabel({ kind: 'paused', since: null }, iso)).toBe('paused')
  })
  it('explains a drain', () => {
    expect(queueStateLabel({ kind: 'draining' }, iso)).toBe('draining (server restarting)')
  })
})

describe('labels', () => {
  it('counts the waiting runs', () => {
    expect(queuedLabel(0)).toBe('nothing pending')
    expect(queuedLabel(3)).toBe('3 pending')
  })
})

describe('queueControl', () => {
  it('is hidden on a read-only server and before health is known', () => {
    expect(queueControl(view(), true)).toEqual({ kind: 'hidden' })
    expect(queueControl(view(), undefined)).toEqual({ kind: 'hidden' })
  })
  it('pauses an open queue and resumes a paused one', () => {
    expect(queueControl(view(), false)).toEqual({ kind: 'pause', disabled: false })
    expect(queueControl(view({ paused: true }), false)).toEqual({ kind: 'resume', disabled: false })
  })
  it('is disabled while the server drains', () => {
    expect(queueControl(view({ draining: true }), false)).toEqual({ kind: 'pause', disabled: true })
  })
})

describe('queueRows', () => {
  const now = Date.parse('2026-10-22T10:20:00Z')
  it('orders the waiting runs next first and links each to its run', () => {
    const rows = queueRows(view({ queued: [
      entry('r2', { position: 2, target: 'a.py:x,a.py:y', command: 'run', triggered_by: 'schedule', schedule_id: 'a.py:x' }),
      entry('r1', { position: 1 }),
    ] }), iso, now)
    expect(rows.map((r) => r.runId)).toEqual(['r1', 'r2'])
    expect(rows[0]).toEqual({
      control: entry('r1').control,
      runId: 'r1',
      state: 'waiting',
      position: '#1',
      target: 'all assets',
      command: 'get',
      trigger: 'api',
      scheduleId: null,
      queuedAt: '2026-10-22T10:00:00Z',
      elapsed: '20m',
      starts: 'no estimate',
      waitingFor: null,
      href: '/runs?run=r1',
    })
    expect(rows[1]).toMatchObject({ position: '#2', target: 'a.py:x,a.py:y', command: 'run', trigger: 'schedule', scheduleId: 'a.py:x' })
  })
  it("says when a waiting run is expected to start, as the server's estimate and rounded up", () => {
    const soon = entry('r1', { estimated_start_at: '2026-10-22T10:20:38Z' })
    const later = entry('r2', { position: 2, estimated_start_at: '2026-10-22T10:27:10Z' })
    const running = entry('live', { status: 'running', position: null })
    const rows = queueRows(view({ running: [running], queued: [soon, later] }), iso, now)
    // 38s and 7m10s from now: never said to be sooner, never to the second.
    expect(rows.map((r) => r.starts)).toEqual([null, 'starts in ~40s', 'starts in ~8m'])
    expect(startsLabel('2026-10-22T10:19:00Z', now)).toBe('starting')
    // No estimate from a paused or draining queue or a read-only server: said, not blank.
    expect(startsLabel(null, now)).toBe('no estimate')
  })
  it('says a run queued on a draining server waits for the restart', () => {
    const rows = queueRows(view({ draining: true, queued: [entry('r1', { waiting_for: 'restart' }), entry('r2', { position: 2 })] }), iso, now)
    expect(rows.map((r) => r.waitingFor)).toEqual(['after restart', null])
  })
  it('puts an entry without a position last', () => {
    expect(queueRows(view({ queued: [entry('a', { position: null }), entry('b', { position: 1 })] }), iso, now).map((r) => r.position)).toEqual(['#1', '–'])
  })
  it('lists the running runs first, marked running, with how long each has run', () => {
    const running = entry('live', { status: 'running', position: null, queued_at: '2026-10-22T09:00:00Z' })
    const rows = queueRows(view({ running: [running], queued: [entry('r1')] }), iso, now)
    expect(rows.map((r) => [r.runId, r.state, r.position, r.elapsed])).toEqual([
      ['live', 'running', 'running', '1h 20m'],
      ['r1', 'waiting', '#1', '20m'],
    ])
  })
  it('counts a running run from its start when the run list knows it', () => {
    const running = entry('live', { status: 'running', position: null, queued_at: '2026-10-22T09:00:00Z' })
    const rows = queueRows(view({ running: [running] }), iso, now, (id) => (id === 'live' ? '2026-10-22T10:15:30Z' : null))
    expect(rows[0]!.elapsed).toBe('4m')
  })
})

describe('waitLabel', () => {
  it('says the two largest units', () => {
    expect(waitLabel(12.6)).toBe('12s')
    expect(waitLabel(20 * 60 + 5)).toBe('20m')
    expect(waitLabel(2 * 3600)).toBe('2h')
    expect(waitLabel(2 * 3600 + 5 * 60)).toBe('2h 5m')
    expect(waitLabel(3 * 86400 + 4 * 3600)).toBe('3d 4h')
    expect(waitLabel(-5)).toBe('0s')
  })
})

describe('queueStatus', () => {
  const now = Date.parse('2026-10-22T10:20:00Z')
  const live = entry('live', { status: 'running', position: null })
  it('is nothing without a queue: idle, or a run with nothing behind it', () => {
    expect(queueStatus(view(), now)).toBeNull()
    expect(queueStatus(view({ running: [live] }), now)).toBeNull()
  })
  it('counts the running and waiting runs and how long the oldest has waited', () => {
    const status = queueStatus(view({ running: [live], queued: [entry('a', { queued_at: '2026-10-22T10:15:00Z' }), entry('b', { position: 2, queued_at: '2026-10-22T10:00:00Z' })] }), now)
    expect(status).toEqual({ running: 1, waiting: 2, oldestWaitSeconds: 1200, paused: false, draining: false })
    expect(queueStatusLabel(status!)).toBe('1 running · 2 waiting · oldest 20m')
  })
  it('says a queue that holds work back, waiting or not', () => {
    const paused = queueStatus(view({ paused: true }), now)!
    expect(queueStatusLabel(paused)).toBe('0 running · 0 waiting · paused')
    expect(queueStatusLabel(queueStatus(view({ paused: true, draining: true, queued: [entry('a')] }), now)!)).toBe('0 running · 1 waiting · oldest 20m · draining')
  })
})

describe('queueSummary', () => {
  const now = Date.parse('2026-10-22T10:20:00Z')
  it('names the oldest wait and what starts next', () => {
    expect(queueSummary(view({ queued: [entry('b', { position: 2, target: 'b.py:y' }), entry('a', { target: 'a.py:x', queued_at: '2026-10-22T10:10:00Z' })] }), now))
      .toBe('oldest waiting 20m · next a.py:x')
  })
  it('is nothing while nothing waits', () => {
    expect(queueSummary(view({ paused: true }), now)).toBeNull()
  })
})

describe('queuePollInterval', () => {
  it('polls faster while anything runs or waits', () => {
    expect(queuePollInterval(undefined)).toBe(QUEUE_POLL_IDLE_MS)
    expect(queuePollInterval(view())).toBe(QUEUE_POLL_IDLE_MS)
    expect(queuePollInterval(view({ queued: [entry('r1')] }))).toBe(QUEUE_POLL_BUSY_MS)
    expect(queuePollInterval(view({ running: [entry('r1', { status: 'running', position: null })] }))).toBe(QUEUE_POLL_BUSY_MS)
  })
})

describe('healthQueueLabel', () => {
  it('notes waiting runs and a pause; nothing for an empty open queue', () => {
    expect(healthQueueLabel(undefined)).toBeNull()
    expect(healthQueueLabel({ paused: false, queued: 0, running: 1, max_runs: 4, capacity: null })).toBeNull()
    expect(healthQueueLabel({ paused: false, queued: 3, running: 4, max_runs: 4, capacity: null })).toBe('3 pending')
    expect(healthQueueLabel({ paused: true, queued: 3, running: 0, max_runs: 4, capacity: null })).toBe('3 pending · paused')
    expect(healthQueueLabel({ paused: true, queued: 0, running: 0, max_runs: 4, capacity: null })).toBe('queue paused')
  })
})

describe('queueMatters', () => {
  const idle = { running: [], queued: [], paused: false, draining: false, capacity: null } as unknown as QueueView
  it('is nothing for an idle queue', () => expect(queueMatters(idle)).toBe(false))
  it('shows work, and a queue holding work back', () => {
    expect(queueMatters({ ...idle, running: [{}] } as unknown as QueueView)).toBe(true)
    expect(queueMatters({ ...idle, paused: true })).toBe(true)
    expect(queueMatters({ ...idle, draining: true })).toBe(true)
  })
})
