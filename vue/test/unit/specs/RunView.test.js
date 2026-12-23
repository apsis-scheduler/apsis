import Vue from 'vue'
import RunView from '@/views/RunView'
import store from '@/store.js'

jest.mock('@/websocket.js', () => ({
  Socket: class { open() {} close() {} },
}))

Vue.component('router-link', { render: h => h('a') })
Vue.prototype.$route = { query: {} }

describe('RunView.vue', () => {
  it('shows the run and job in the title and the run state as the favicon', async () => {
    document.head.innerHTML = '<link rel="icon" href="/static/favicon.svg">'
    const favicon = () => document.querySelector('link[rel="icon"]').getAttribute('href')
    global.fetch = jest.fn(() => new Promise(() => {}))
    store.state.runs = new Map([['r1', {
      run_id: 'r1',
      job_id: 'test/job',
      args: {},
      state: 'success',
      times: {},
    }]])

    const vm = new (Vue.extend(RunView))({
      propsData: { run_id: 'r1' },
    }).$mount()
    await vm.$nextTick()
    expect(document.title).toEqual('r1 - test/job - apsis')
    const icon = decodeURIComponent(favicon())
    expect(icon).toContain('xmlns="http://www.w3.org/2000/svg"')
    expect(icon).toContain('fill="#40a060"')

    vm.$destroy()
    expect(favicon()).toEqual('/static/favicon.svg')
  })

  it('resets the favicon when the run is missing', async () => {
    document.head.innerHTML = '<link rel="icon" href="/static/favicon.svg">'
    const favicon = () => document.querySelector('link[rel="icon"]').getAttribute('href')
    let respond
    global.fetch = jest.fn(() => new Promise(resolve => { respond = resolve }))
    store.state.runs = new Map([['r1', {
      run_id: 'r1',
      job_id: 'test/job',
      args: {},
      state: 'new',
      times: {},
    }]])

    const vm = new (Vue.extend(RunView))({
      propsData: { run_id: 'r1' },
    }).$mount()
    await vm.$nextTick()
    expect(favicon()).not.toEqual('/static/favicon.svg')

    respond({ok: false, status: 404})
    await new Promise(resolve => setTimeout(resolve))
    expect(favicon()).toEqual('/static/favicon.svg')
  })

  it('links to the rerun batch of a run in one', async () => {
    global.fetch = jest.fn(() => new Promise(() => {}))
    const run = {run_id: 'r1', job_id: 'test/job', args: {}, state: 'success', times: {}}
    store.state.runs = new Map([['r1', run]])
    const link = {
      props: ['to'],
      render(h) { return h('a', {attrs: {'data-to': JSON.stringify(this.to)}}, this.$slots.default) },
    }
    const vm = new (Vue.extend(RunView))({
      components: {'router-link': link},
      propsData: { run_id: 'r1' },
    }).$mount()
    const row = () => Array.from(vm.$el.querySelectorAll('th'))
      .find(th => th.textContent.trim() === 'rerun batch')

    vm.run = {...run, meta: {}}
    await vm.$nextTick()
    expect(row()).toBe(undefined)

    vm.run = {...run, meta: {rerun_batch: {id: 'b1'}}}
    await vm.$nextTick()
    const anchor = row().nextElementSibling.querySelector('a')
    expect(anchor.textContent.trim()).toEqual('b1')
    expect(JSON.parse(anchor.getAttribute('data-to'))).toEqual({name: 'rerun-batch', params: {batch_id: 'b1'}})
    vm.$destroy()
  })

  it('shows what was changed when a run was rerun', async () => {
    global.fetch = jest.fn(() => new Promise(() => {}))
    const run = {run_id: 'r1', job_id: 'test/job', args: {}, state: 'success', times: {}}
    store.state.runs = new Map([['r1', run]])
    const vm = new (Vue.extend(RunView))({ propsData: { run_id: 'r1' } }).$mount()
    const lines = async meta => {
      vm.run = {...run, meta}
      await vm.$nextTick()
      const th = Array.from(vm.$el.querySelectorAll('th'))
        .find(th => th.textContent.trim() === 'rerun changes')
      return th && Array.from(th.nextElementSibling.children, el => el.textContent.replace(/\s+/g, ' ').trim())
    }
    const env = {from: 'stable-1', to: 'stable-2'}
    const command = {from: ['load', '--date', '2026-12-05'], to: ['load', '--force']}
    const commandLines = [
      'command from', '[ "load", "--date", "2026-12-05" ]', 'to', '[ "load", "--force" ]',
    ]

    expect(await lines({})).toBe(undefined)
    expect(await lines({rerun_changes: {user: 'someone', env}}))
      .toEqual(['env from stable-1 to stable-2', 'by someone'])
    expect(await lines({rerun_changes: {user: 'someone', command}}))
      .toEqual([...commandLines, 'by someone'])
    expect(await lines({rerun_changes: {user: 'someone', env, command}}))
      .toEqual(['env from stable-1 to stable-2', ...commandLines, 'by someone'])
    vm.$destroy()
  })

  // mounts a run page with `messages` in its run log and returns the cell of each
  async function logCells(...messages) {
    global.fetch = jest.fn(() => new Promise(() => {}))
    const run = {run_id: 'r1', job_id: 'test/job', args: {}, state: 'success', times: {}}
    store.state.runs = new Map([['r1', run]])
    const link = {
      props: ['to'],
      render(h) { return h('a', {attrs: {'data-to': JSON.stringify(this.to)}}, this.$slots.default) },
    }
    const vm = new (Vue.extend(RunView))({
      components: {'router-link': link},
      propsData: { run_id: 'r1' },
    }).$mount()
    vm.runLog = messages.map(message => ({timestamp: '2026-12-22T18:12:00Z', message}))
    await vm.$nextTick()
    return Array.from(vm.$el.querySelectorAll('.run-log td'))
  }

  it('links the batch a run log line names', async () => {
    const messages = [
      'in rerun batch b41, waits on r40',
      'started rerun batch b42 by someone',
      'cancelled rerun batch b43',
    ]
    const cells = await logCells(...messages)
    expect(cells.map(td => td.textContent)).toEqual(messages)
    const links = cells.map(td => Array.from(td.querySelectorAll('a'),
      a => [a.textContent, JSON.parse(a.getAttribute('data-to'))]))
    expect(links).toEqual(['b41', 'b42', 'b43'].map(
      id => [[id, {name: 'rerun-batch', params: {batch_id: id}}]]))
  })

  it('shows a run log line without a batch as text', async () => {
    const [cell] = await logCells('scheduled: now <b>by</b> someone')
    expect(cell.textContent).toEqual('scheduled: now <b>by</b> someone')
    expect(cell.children.length).toBe(0)
  })

  it('links nothing in a run log line that only looks like it names a batch', async () => {
    const messages = ['see batch b41', 'prerun batch b41', 'rerun batch b41x', 'rerun batch 41']
    const cells = await logCells(...messages)
    expect(cells.map(td => td.textContent)).toEqual(messages)
    expect(cells.map(td => td.querySelector('a'))).toEqual([null, null, null, null])
  })
})
