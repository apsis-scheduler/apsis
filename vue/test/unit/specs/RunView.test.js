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
})
