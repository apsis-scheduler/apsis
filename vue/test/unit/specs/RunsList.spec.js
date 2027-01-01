import Vue from 'vue'
import RunsList from '@/components/RunsList'
import router from '@/router'
import { clearRunState, processMsgs } from '@/runs.js'
import store from '@/store.js'

jest.useFakeTimers()

// jsdom has no resize observer
window.ResizeObserver = class { observe() {} disconnect() {} }

const QUERY = {time: '2026-10-14T11:30:00+00:00', show: 50, grouping: true}

function run(run_id, job_id, state, hour) {
  return {run_id, job_id, args: {}, state, times: {schedule: `2026-10-14T${hour}:00:00+00:00`}}
}

function summaries(...runs) {
  return runs.map(r => ({type: 'run_summary', run_summary: r}))
}

function groups(windowed) {
  const vm = new (Vue.extend(RunsList))({propsData: {query: QUERY, windowed}})
  return vm.groups
}

describe('RunsList run window', () => {
  beforeEach(() => {
    clearRunState(store.state)
    store.state.scopeLoading = false
    processMsgs(summaries(run('r1', 'a', 'success', '10'), run('r2', 'b', 'scheduled', '12')), store.state)
    processMsgs([{
      type: 'run_window',
      groups: {r1: 4, r2: 3},
      earlier: {time: '2026-10-14T10:00:00+00:00', stopped: false},
      later: {time: '2026-10-14T12:00:00+00:00', stopped: false},
    }], store.state)
    // a newer run of a after init
    processMsgs(summaries(run('r4', 'a', 'success', '11')), store.state)
  })

  test('windowed adds server group counts and edges', () => {
    const g = groups(true)
    expect(g.groups.map(r => r.run_id)).toEqual(['r2', 'r4'])
    expect(g.counts).toEqual({r2: 3, r4: 5})
    expect([g.earlierMore, g.earlierTime]).toEqual([true, '2026-10-14T10:00:00+00:00'])
    expect([g.laterMore, g.laterTime]).toEqual([true, '2026-10-14T12:00:00+00:00'])
    expect([g.earlierStopped, g.laterStopped]).toEqual([false, false])
  })

  test('windowed marks an edge where the server walk stopped', () => {
    processMsgs([{
      type: 'run_window',
      groups: {r1: 4, r2: 3},
      earlier: {time: '2026-10-14T10:00:00+00:00', stopped: true},
      later: null,
    }], store.state)
    const g = groups(true)
    expect([g.earlierMore, g.earlierStopped, g.laterMore]).toEqual([true, true, false])
  })

  test('windowed shows no more runs once the server window has no edges', () => {
    processMsgs([{type: 'run_window', groups: {r1: 4, r2: 3}, earlier: null, later: null}], store.state)
    const g = groups(true)
    expect([g.earlierMore, g.laterMore]).toEqual([false, false])
  })

  test('windowed shows a loading row and no edges while a new window loads', () => {
    store.state.scopeLoading = true
    const vm = new (Vue.extend(RunsList))({router, propsData: {query: QUERY, windowed: true}}).$mount()
    expect(Array.from(vm.$el.querySelectorAll('td.note'), td => td.textContent.trim())).toEqual(['Loading runs.'])
    expect(Array.from(vm.$el.querySelectorAll('.controls button'), b => b.disabled)).toEqual([true, true])
  })

  test('edge notes say more rows follow, or how far the server looked without finding any', () => {
    const notes = (earlier, later) => {
      processMsgs([{type: 'run_window', groups: {r1: 4, r2: 3}, earlier, later}], store.state)
      const vm = new (Vue.extend(RunsList))({router, propsData: {query: QUERY, windowed: true}}).$mount()
      return Array.from(vm.$el.querySelectorAll('td.note'), td => td.textContent.replace(/\s+/g, ' ').trim())
    }
    const edge = (hour, stopped) => ({time: `2026-10-14T${hour}:00:00+00:00`, stopped})
    expect(notes(edge('10', false), edge('12', false))).toEqual(['more later rowsLater', 'more earlier rowsEarlier'])
    expect(notes(edge('10', true), edge('12', true))).toEqual([
      'no later rows up to 2026-10-14 12:00:00Look later',
      'no earlier rows back to 2026-10-14 10:00:00Look earlier',
    ])
  })

  test('the edge buttons move to the time at their edge', () => {
    const vm = new (Vue.extend(RunsList))({router, propsData: {query: QUERY, windowed: true}}).$mount()
    const times = Array.from(vm.$el.querySelectorAll('td.note button'), button => {
      button.click()
      return vm.time
    })
    expect(times).toEqual(['2026-10-14T12:00:00+00:00', '2026-10-14T10:00:00+00:00'])
  })

  test('an empty window says which times it looked between', () => {
    const note = (earlier, later) => {
      clearRunState(store.state)
      processMsgs([{type: 'run_window', groups: {}, earlier, later}], store.state)
      const vm = new (Vue.extend(RunsList))({router, propsData: {query: QUERY, windowed: true}}).$mount()
      return vm.$el.querySelector('td.note').textContent.trim()
    }
    const [earlier, later] = [{time: '2026-10-14T10:00:00+00:00'}, {time: '2026-10-14T12:00:00+00:00'}]
    expect(note(earlier, later)).toBe('No runs between 2026-10-14 10:00:00 and 2026-10-14 12:00:00.')
    expect(note(earlier, null)).toBe('No runs after 2026-10-14 10:00:00.')
    expect(note(null, later)).toBe('No runs before 2026-10-14 12:00:00.')
    expect(note(null, null)).toBe('No runs.')
  })

  test('not windowed uses local runs only', () => {
    const g = groups(false)
    expect(g.groups.map(r => r.run_id)).toEqual(['r2', 'r4'])
    expect(g.counts).toEqual({r2: 1, r4: 2})
    expect([g.earlierMore, g.laterMore]).toEqual([false, false])
  })
})
