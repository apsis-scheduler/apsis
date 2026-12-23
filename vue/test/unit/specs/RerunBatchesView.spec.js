import Vue from 'vue'
import { clearRunState, processMsgs } from '@/runs'
import store from '@/store.js'
import RerunBatchesView from '@/views/RerunBatchesView'

jest.mock('@/summary.js', () => Object.assign(
  {}, require.requireActual('@/summary.js'), {setSummaryScope: jest.fn()},
))

Vue.component('router-link', {
  props: ['to'],
  render(h) { return h('a', {attrs: {'data-to': JSON.stringify(this.to)}}, this.$slots.default) },
})

function run(run_id, state, rerun_batch) {
  const times = {schedule: '2026-12-22T18:12:00Z'}
  return {run_id, job_id: 'prices/load', args: {date: '2026-12-05'}, state, times, rerun_batch}
}

function receive(...runs) {
  processMsgs(runs.map(r => ({type: 'run_summary', run_summary: r})), store.state)
}

// the text of each cell of each row, without the tooltips
function rows(vm) {
  return Array.from(vm.$el.querySelectorAll('tbody tr'), tr => Array.from(tr.children, td => {
    const cell = td.cloneNode(true)
    cell.querySelectorAll('.tooltiptext').forEach(el => el.remove())
    return cell.textContent.replace(/\s+/g, ' ').trim()
  }))
}

describe('RerunBatchesView', () => {
  let vm

  beforeEach(() => {
    clearRunState(store.state)
    vm = new (Vue.extend(RerunBatchesView))().$mount()
  })

  afterEach(() => {
    store.state.scopeLoading = false
    vm.$destroy()
  })

  it('says it is loading until the batch runs arrive', async () => {
    store.state.scopeLoading = true
    await vm.$nextTick()
    expect(vm.$el.textContent).toContain('Loading batches.')
    expect(vm.$el.textContent).not.toContain('No rerun batches')
  })

  it('says when no loaded run is in a batch', async () => {
    receive(run('r1', 'success'))
    await vm.$nextTick()
    expect(vm.$el.textContent).toContain('No rerun batches.')
    expect(vm.$el.querySelector('table')).toBe(null)
  })

  it('says when no batch has its first run loaded', async () => {
    receive(run('r101', 'waiting', {id: 'b100'}))
    await vm.$nextTick()
    expect(vm.$el.textContent).toContain('No rerun batches.')
    expect(vm.$el.querySelector('table')).toBe(null)
  })

  it('lists batches newest first, with what is known of each from the loaded runs', async () => {
    const header = {id: 'b9', user: 'someone', time: '2026-12-22T18:12:00+00:00', run_id: 'r1', choice: 'not-succeeded'}
    receive(
      run('r1', 'failure'),
      run('r9', 'success', header),
      run('r12', 'success', {id: 'b9'}),
      // a first run whose summary has no batch
      run('r50', 'success'),
      run('r51', 'error', {id: 'b50'}),
      // the first run of this one isn't loaded
      run('r101', 'waiting', {id: 'b100'}),
    )
    await vm.$nextTick()

    const job = 'prices/load(date=2026-12-05)'
    expect(rows(vm)).toEqual([
      ['b50', job, '', '', '', '1', '1 error'],
      ['b9', job, '2026-12-22 18:12:00', 'someone', 'failed', '2', '2 success'],
    ])
    const link = vm.$el.querySelector('tbody a')
    expect(JSON.parse(link.getAttribute('data-to'))).toEqual({name: 'rerun-batch', params: {batch_id: 'b50'}})
  })

  it('counts the states as runs change', async () => {
    const counts = () => rows(vm).map(cells => cells.slice(5))
    receive(run('r9', 'running', {id: 'b9'}), run('r10', 'waiting', {id: 'b9'}))
    await vm.$nextTick()
    expect(counts()).toEqual([['2', '1 waiting1 running']])

    receive(run('r9', 'success', {id: 'b9'}), run('r10', 'running', {id: 'b9'}), run('r11', 'waiting', {id: 'b9'}))
    await vm.$nextTick()
    expect(counts()).toEqual([['3', '1 waiting1 running1 success']])
  })
})
