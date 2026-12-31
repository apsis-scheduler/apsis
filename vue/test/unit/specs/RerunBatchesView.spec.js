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
  const lastUrl = () => decodeURIComponent(fetches[fetches.length - 1].url)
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

  // the text box of a field in the filters panel
  const box = name => Array.from(vm.$el.querySelectorAll('.controls .label'))
    .find(label => label.textContent.trim() === name + ':').parentNode.querySelector('input')

  // types in a box and leaves it
  async function type(name, text) {
    const input = box(name)
    input.value = text
    input.dispatchEvent(new Event('input', {bubbles: true}))
    input.dispatchEvent(new Event('change', {bubbles: true}))
    await flush()
  }

  const picked = () => Array.from(
    vm.$el.querySelectorAll('.combo input[type=checkbox]:not(#all-states)'))
    .filter(input => input.checked).map(input => input.id)

  beforeEach(async () => {
    router = new Router({mode: 'abstract'})
    store.state.errors.errors = []
    store.setTimeZone('UTC')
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

  it('sends each filter in the panel to the server', async () => {
    await respond(page([batch('b1')]))
    store.setTimeZone('America/New_York')
    fetches = []
    await type('Job', ' load  prices ')
    expect(lastUrl()).toBe(API + '?job=load&job=prices')
    await click(vm.$el.querySelector('#all-states'))
    // with no state picked nothing matches
    expect(ids()).toEqual([])
    await click(vm.$el.querySelector('#failure'))
    await type('Started by', 'ann')
    await type('From run', 'r7')
    await type('Since', '2026-12-01 09:30')
    await type('Until', '2026-12-05')
    const sent = API + '?job=load&job=prices&state=failure&user=ann&run_id=r7'
      + '&since=2026-12-01T14:30:00Z&until=2026-12-06T05:00:00Z'
    expect(lastUrl()).toBe(sent)

    // the reply for filters since changed is dropped
    await respond(page([batch('b9')]))
    expect(ids()).toEqual(['b1'])
    fetches = fetches.slice(-1)
    await respond(page([]))
    expect(vm.$el.textContent).toContain('No batches match.')
    await advance(15000)
    expect(lastUrl()).toBe(sent)
  })

  it('shows a filter the server rejects as an error and keeps the rows', async () => {
    await respond(page([batch('b1')], true))
    await type('Since', 'soon')
    expect(lastUrl()).toBe(API + '?since=soon')
    await respond({ok: false, status: 400, text: async () => 'invalid since'})
    expect(store.state.errors.errors.map(e => e.message))
      .toEqual(['fetch ' + API + '?since=soon 400 invalid since'])
    expect(ids()).toEqual(['b1'])
    expect(button()).toBe(null)
  })

  it('keeps the filters in the url', async () => {
    vm.$destroy()
    fetches = []
    const query = {
      keywords: 'load,prices',
      states: 'failure,error',
      user: 'ann',
      run_id: 'r7',
      since: '2026-12-01',
      until: 'today,09:30',
      args: 'region=us',
    }
    router.push({query})
    await open()
    expect(urls()[0]).toContain(API + '?job=load&job=prices&state=failure&state=error&user=ann&run_id=r7&since=')
    expect(['Job', 'Started by', 'From run', 'Since', 'Until'].map(name => box(name).value))
      .toEqual(['load prices', 'ann', 'r7', '2026-12-01', 'today 09:30'])
    expect(picked()).toEqual(['failure', 'error'])
    const of = (id, region) => batch(id, {success: 1}, {args: {region}})
    await respond(page([of('b2', 'eu'), of('b1', 'us')]))
    expect(ids()).toEqual(['b1'])
    await click(vm.$el.querySelector('.run-arg.selected'))
    expect(ids()).toEqual(['b2', 'b1'])
    expect(router.currentRoute.query).toEqual(Object.assign({}, query, {args: undefined}))

    // as the navbar link does
    fetches = []
    router.push({query: {}})
    await flush()
    expect(urls()).toEqual([API])
    expect(box('Job').value).toBe('')
    expect(picked().length).toBe(10)

    // as back does
    router.push({query: {states: 'success'}})
    await flush()
    expect(lastUrl()).toBe(API + '?state=success')
    expect(picked()).toEqual(['success'])
  })

  it('filters by the user whose name is clicked', async () => {
    await respond(page([batch('b1')]))
    await click(vm.$el.querySelector('.user'))
    expect(lastUrl()).toBe(API + '?user=someone')
    expect(box('Started by').value).toBe('someone')
    expect(router.currentRoute.query).toEqual({user: 'someone'})
  })

  it('drops rows which stop matching, keeping those pushed off the first page', async () => {
    await type('Job', 'load')
    fetches.shift()
    await respond(page([batch('b3'), batch('b2')], true))
    await advance(15000)
    await respond(page([batch('b4'), batch('b3')], true))
    expect(ids()).toEqual(['b4', 'b3', 'b2'])
    await advance(15000)
    await respond(page([batch('b4'), batch('b2')], true))
    expect(ids()).toEqual(['b4', 'b2'])
    // the page can end on a batch which wasn't loaded
    await advance(15000)
    await respond(page([batch('b4'), batch('b1')], true))
    expect(ids()).toEqual(['b4', 'b1'])
    await advance(15000)
    await respond(page([]))
    expect(vm.$el.textContent).toContain('No batches match.')
    expect(button()).toBe(null)
  })

  it('shows older batches, reading on past the ones filtered out', async () => {
    vm.$destroy()
    fetches = []
    router.push({query: {keywords: 'load', args: 'date=2026-12-05'}})
    await open()
    const other = id => batch(id, {failure: 2}, {args: {date: '2026-12-04'}})
    await respond(page([other('b40')], true))
    expect(vm.$el.textContent).toContain('No batches match. Older batches are not loaded yet.')
    await click(button())
    expect(urls()).toEqual([API + '?job=load&before=b40'])
    await respond(page([other('b30')], true))
    await respond(page([batch('b20')]))
    expect(ids()).toEqual(['b20'])
    expect(button()).toBe(null)
  })
})
