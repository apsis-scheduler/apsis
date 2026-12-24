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

const header = id =>
  ({id, user: 'someone', time: '2026-12-22T18:12:00+00:00', run_id: 'r1', choice: 'not-succeeded'})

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

  it('lists batches newest first, with what is known of each from the loaded runs', async () => {
    receive(
      run('r1', 'failure'),
      run('r9', 'success', header('b9')),
      run('r12', 'success', {id: 'b9'}),
      run('r50', 'error', {...header('b50'), job_id: 'prices/start', args: {date: '2026-12-04'}}),
      // the first run of this one isn't loaded
      run('r101', 'waiting', {id: 'b100'}),
    )
    await vm.$nextTick()

    const job = 'prices/load(date=2026-12-05)'
    expect(rows(vm)).toEqual([
      ['b50', 'prices/start(date=2026-12-04)', '2026-12-22 18:12:00', 'someone', '1 error'],
      ['b9', job, '2026-12-22 18:12:00', 'someone', '2 success'],
    ])
    const link = vm.$el.querySelector('tbody a')
    expect(JSON.parse(link.getAttribute('data-to'))).toEqual({name: 'rerun-batch', params: {batch_id: 'b50'}})
  })

  it('counts the states as runs change', async () => {
    const counts = () => rows(vm).map(cells => cells.slice(4))
    receive(run('r9', 'running', header('b9')), run('r10', 'waiting', {id: 'b9'}))
    await vm.$nextTick()
    expect(counts()).toEqual([['1 waiting1 running']])

    receive(run('r9', 'success', header('b9')), run('r10', 'running', {id: 'b9'}), run('r11', 'waiting', {id: 'b9'}))
    await vm.$nextTick()
    expect(counts()).toEqual([['1 waiting1 running1 success']])
  })

  describe('Show older', () => {
    const button = () => vm.$el.querySelector('button.older')
    const older = (id, counts = {failure: 2}) =>
      ({...header(id), job_id: 'prices/start', args: {date: '2026-12-04'}, counts})
    const reply = (batches, more) => ({ok: true, json: () => Promise.resolve({batches, more})})
    const settle = () => new Promise(resolve => setTimeout(resolve))
    const urls = () => global.fetch.mock.calls.map(([url]) => url.pathname + url.search)

    beforeEach(() => {
      global.fetch = jest.fn()
    })

    afterEach(() => {
      delete global.fetch
      store.state.errors.errors = []
    })

    it('reads from the newest past the batches shown until there are no more', async () => {
      receive(run('r50', 'success', header('b50')), run('r90', 'success', header('b90')))
      global.fetch
        // b50 has a run which is not loaded
        .mockReturnValueOnce(Promise.resolve(reply(
          [older('b90', {failure: 1}), older('b50', {success: 1, failure: 1})], true)))
        .mockReturnValueOnce(Promise.resolve(reply([older('b30'), older('b20')], true)))
      await vm.$nextTick()

      button().click()
      await vm.$nextTick()
      expect([button().textContent.trim(), button().disabled]).toEqual(['Loading...', true])
      await settle()

      expect(rows(vm).map(cells => [cells[0], cells[4]]))
        .toEqual([['b90', '1 success'], ['b50', '1 success1 failure'], ['b30', '2 failure'], ['b20', '2 failure']])
      expect(rows(vm)[2])
        .toEqual(['b30', 'prices/start(date=2026-12-04)', '2026-12-22 18:12:00', 'someone', '2 failure'])
      expect([button().textContent.trim(), button().disabled]).toEqual(['Show older', false])

      // batches showing up below the last page do not move the cursor, and rows already shown stay
      // as they are unless the server counts more of their runs
      receive(run('r20', 'running', header('b20')), run('r5', 'success', header('b5')))
      global.fetch.mockReturnValueOnce(Promise.resolve(reply([older('b10'), older('b5', {failure: 1})], false)))
      await vm.$nextTick()
      button().click()
      await settle()

      expect(urls()).toEqual(['b999999999999999999', 'b50', 'b20'].map(id => '/api/v1/rerun_batches?before=' + id))
      expect(rows(vm).map(cells => [cells[0], cells[4]])).toEqual([
        ['b90', '1 success'], ['b50', '1 success1 failure'], ['b30', '2 failure'], ['b20', '2 failure'],
        ['b10', '2 failure'], ['b5', '1 success'],
      ])
      expect(button()).toBe(null)
    })

    it('shows why a load failed and can be clicked again', async () => {
      const url = 'http://localhost/api/v1/rerun_batches?before=b999999999999999999'
      global.fetch
        .mockReturnValueOnce(Promise.resolve({ok: false, status: 500, text: () => Promise.resolve('boom')}))
        .mockImplementationOnce(() => Promise.reject(new Error('offline')))

      button().click()
      await settle()
      button().click()
      await settle()

      expect(store.state.errors.errors.map(e => e.message))
        .toEqual([`fetch ${url} 500 boom`, `fetch ${url} Error: offline`])
      expect([button().textContent.trim(), button().disabled]).toEqual(['Show older', false])
    })
  })
})
