import Vue from 'vue'
import Router from 'vue-router'
import store from '@/store.js'
import RerunBatchesView from '@/views/RerunBatchesView'

jest.mock('@/summary.js', () => Object.assign(
  {}, require.requireActual('@/summary.js'), {setSummaryScope: jest.fn()},
))

jest.useFakeTimers()

Vue.use(Router)

Vue.component('router-link', {
  props: ['to'],
  render(h) { return h('a', {attrs: {'data-to': JSON.stringify(this.to)}}, this.$slots.default) },
})

function batch(id, counts = {success: 2}, fields) {
  return {
    id,
    user: 'someone',
    time: '2026-12-22T18:12:00+00:00',
    run_id: 'r1',
    job_id: 'prices/load',
    args: {date: '2026-12-05'},
    choice: 'not-succeeded',
    planned: 2,
    creating: false,
    counts,
    ...fields,
  }
}

const page = (batches, more = false) => ({ok: true, status: 200, json: async () => ({batches, more})})
const API = 'http://localhost/api/v1/rerun_batches'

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
  let router
  let fetches

  async function flush() {
    for (let i = 0; i < 20; i++)
      await null
  }

  // resolves the oldest pending fetch
  async function respond(response) {
    fetches.shift().resolve(response)
    await flush()
  }

  async function advance(ms) {
    jest.advanceTimersByTime(ms)
    await flush()
  }

  const urls = () => fetches.map(f => f.url)
  const ids = () => rows(vm).map(cells => cells[0])
  const button = () => vm.$el.querySelector('button.older')

  async function open() {
    vm = new (Vue.extend(RerunBatchesView))({router}).$mount()
    await flush()
  }

  async function click(el) {
    el.click()
    await flush()
  }

  // types in the job search box, without pressing enter
  async function search(text) {
    const input = vm.$el.querySelector('input')
    input.value = text
    input.dispatchEvent(new Event('input', {bubbles: true}))
    await flush()
  }

  beforeEach(async () => {
    router = new Router({mode: 'abstract'})
    store.state.errors.errors = []
    fetches = []
    global.fetch = jest.fn(url => new Promise((resolve, reject) => {
      fetches.push({url: url.toString(), resolve, reject})
    }))
    await open()
  })

  afterEach(() => {
    vm.$destroy()
    delete global.fetch
  })

  it('lists the batches the server sends, after saying it is loading', async () => {
    expect(vm.$el.textContent).toContain('Loading batches.')
    await respond(page([]))
    expect(vm.$el.textContent).toContain('No rerun batches.')
    await advance(15000)
    await respond(page([batch('b50', {error: 1}), batch('b9')]))
    expect(rows(vm)).toEqual([
      ['b50', 'prices/load date=2026-12-05', '2026-12-22 18:12:00', 'someone', '1 error'],
      ['b9', 'prices/load date=2026-12-05', '2026-12-22 18:12:00', 'someone', '2 success'],
    ])
    expect(JSON.parse(vm.$el.querySelector('tbody a').getAttribute('data-to')))
      .toEqual({name: 'rerun-batch', params: {batch_id: 'b50'}})
  })

  it('reads the first page again', async () => {
    await respond(page([batch('b1', {running: 1})]))
    await advance(3000)
    expect(urls()).toEqual([API])
    await respond(page([batch('b2'), batch('b1')]))
    expect(ids()).toEqual(['b2', 'b1'])
  })

  it('filters by job and by clicked args, kept in the url', async () => {
    vm.$destroy()
    fetches = []
    router.push({query: {args: 'region=us'}})
    await open()
    const of = (id, job_id, region) => batch(id, {success: 1}, {job_id, args: {region}})
    await respond(page([of('b3', 'prices/start', 'eu'), of('b2', 'prices/start', 'us'), of('b1', 'prices/load', 'us')]))
    expect(ids()).toEqual(['b2', 'b1'])

    await search('zzz')
    expect(vm.$el.textContent).toContain('No batches match.')
    await search('LOAD pri')
    expect(ids()).toEqual(['b1'])
    expect(router.currentRoute.query).toEqual({keywords: 'LOAD,pri', args: 'region=us'})
    await search('')
    await click(vm.$el.querySelector('.run-arg.selected'))
    expect(ids()).toEqual(['b3', 'b2', 'b1'])

    // as the navbar link and back do
    router.push({query: {keywords: 'start', args: 'region=eu'}})
    await flush()
    expect(ids()).toEqual(['b3'])
  })

  it('shows older batches, reading on past the ones filtered out', async () => {
    const start = id => batch(id, {failure: 2}, {job_id: 'prices/start'})
    await respond(page([start('b40')], true))
    await search('load')
    await click(button())
    expect(urls()).toEqual([API + '?before=b40'])
    await respond(page([start('b30')], true))
    await respond(page([batch('b20')]))
    expect(ids()).toEqual(['b20'])
    expect(button()).toBe(null)
  })
})
