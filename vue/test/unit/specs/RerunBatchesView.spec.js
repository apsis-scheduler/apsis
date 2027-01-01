import Vue from 'vue'
import Router from 'vue-router'
import store from '@/store.js'
import RerunBatchesView from '@/views/RerunBatchesView'

jest.mock('@/summary.js', () => Object.assign(
  {}, require.requireActual('@/summary.js'), {setSummaryScope: jest.fn()},
))

jest.useFakeTimers()

// jsdom has no resize observer so tests resize the box by hand
window.ResizeObserver = class {
  constructor(callback) { this.callback = callback }
  observe() {}
  disconnect() {}
}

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
const FIRST = API + '?limit=50'

// the text of each cell of each batch's row, without the tooltips
function rows(vm) {
  return Array.from(vm.$el.querySelectorAll('tbody tr'), tr => Array.from(tr.children, td => {
    const cell = td.cloneNode(true)
    cell.querySelectorAll('.tooltiptext').forEach(el => el.remove())
    return cell.textContent.replace(/\s+/g, ' ').trim()
  // the note and spacer rows have one cell
  })).filter(cells => cells.length > 1)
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
  const notes = () => Array.from(vm.$el.querySelectorAll('td.note'), td => td.textContent.trim())
  // the first cell of every row in the table
  const lines = () => Array.from(vm.$el.querySelectorAll('tbody tr'), tr => tr.firstChild.textContent.trim())

  async function open() {
    vm = new (Vue.extend(RerunBatchesView))({router}).$mount()
    await flush()
  }

  async function click(el) {
    el.click()
    await flush()
  }

  // a field of the filters panel and the first input in it
  const field = name => Array.from(vm.$el.querySelectorAll('.controls .label'))
    .find(label => label.textContent.trim() === name + ':').parentNode
  const box = name => field(name).querySelector('input')
  const arrows = () => Array.from(field('Time').querySelectorAll('button'))
  const showing = () => Array.from(field('Showing').querySelectorAll('span'), el => el.textContent)

  // picks a page size from the list
  async function pick(size) {
    Array.from(field('Show').querySelectorAll('.items > div'))
      .find(item => item.textContent.trim() === size + ' batches')
      .dispatchEvent(new Event('mousedown', {bubbles: true}))
    await flush()
  }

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
    expect(urls()).toEqual([FIRST])
    await respond(page([batch('b2'), batch('b1')]))
    expect(ids()).toEqual(['b2', 'b1'])

    // a full page of newer batches pushes the old rows off the list, which then has older ones
    await advance(15000)
    const newer = Array.from({length: 50}, (_, i) => batch('b' + (52 - i)))
    await respond(page(newer, true))
    expect(ids()).toEqual(newer.map(({id}) => id))
    expect(lines()).toContain('more earlier rowsEarlier')
  })

  it('sends each filter in the panel to the server', async () => {
    expect(Array.from(vm.$el.querySelectorAll('.controls .base'),
      el => el.closest('.controls > div').querySelector('.label').textContent.trim()))
      .toEqual(['Keywords:', 'Run Args:', 'Started by:', 'Run:', 'Time:', 'Order:'])
    await respond(page([batch('b1')]))
    store.setTimeZone('America/New_York')
    fetches = []
    await type('Keywords', ' load  prices ')
    expect(lastUrl()).toBe(API + '?job=load&job=prices&limit=50')
    await click(vm.$el.querySelector('#all-states'))
    // with no state picked nothing matches
    expect(ids()).toEqual([])
    expect(showing()[0]).toBe('')
    expect(arrows().map(arrow => arrow.disabled)).toEqual([true, true])
    await click(vm.$el.querySelector('#failure'))
    await type('Started by', 'ann')
    await type('Run', 'r7')
    await type('Run Args', 'date=2026-12-05  region=us')
    await pick(20)
    await type('Time', '2026-12-01 09:30')
    const sent = API + '?job=load&job=prices&arg=date=2026-12-05&arg=region=us&state=failure'
      + '&user=ann&run_id=r7&limit=20&until=2026-12-01T14:30:00.001Z'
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
    await type('Run Args', 'region')
    const sent = API + '?arg=region&limit=50'
    expect(lastUrl()).toBe(sent)
    await respond({ok: false, status: 400, text: async () => 'invalid arg'})
    expect(store.state.errors.errors.map(e => e.message))
      .toEqual(['fetch ' + sent + ' 400 invalid arg'])
    expect(ids()).toEqual(['b1'])
    expect(notes()).toEqual([])

    // a time which isn't one is said too, and the list goes on as it was
    await type('Time', '2026-02-30')
    expect(store.state.errors.errors.length).toBe(2)
    expect(fetches).toEqual([])
    // a word typed without a value is dropped when an arg is clicked
    await click(vm.$el.querySelector('tbody .run-arg'))
    expect(lastUrl()).toBe(API + '?arg=date=2026-12-05&limit=50')
  })

  it('moves a page earlier and later with the arrows', async () => {
    const at = (id, seconds) => batch(id, {success: 1}, {time: `2026-12-22T18:12:${seconds}+00:00`})
    await respond(page([at('b3', '30.50012345'), at('b2', '20.25012345')], true))
    expect(showing()).toEqual(['2026-12-22 18:12:20', '\u2014', '2026-12-22 18:12:30'])
    const [earlier, later] = arrows()
    expect([earlier.disabled, later.disabled]).toEqual([false, true])

    await click(earlier)
    expect(lastUrl()).toBe(API + '?limit=50&until=2026-12-22T18:12:20.250Z')
    expect(router.currentRoute.query).toEqual({time: '20261222T181220.249Z'})
    expect(box('Time').value).toBe('2026-12-22 18:12:20')
    fetches = fetches.slice(-1)
    await respond(page([at('b1', '10.00000000')]))
    expect([earlier.disabled, later.disabled]).toEqual([true, false])

    // a page later which doesn't reach the newest
    fetches = []
    await click(later)
    expect(lastUrl()).toBe(API + '?limit=50&since=2026-12-22T18:12:20.250Z&order=asc')
    await respond(page([at('b2', '20.25012345'), at('b3', '30.00000000')], true))
    expect(lastUrl()).toBe(API + '?limit=50&until=2026-12-22T18:12:30.001Z')
    expect(router.currentRoute.query).toEqual({time: '20261222T181230Z'})

    // one which does goes back to now
    fetches = []
    await click(later)
    await respond(page([at('b4', '40.00000000')]))
    expect(lastUrl()).toBe(FIRST)
    expect(router.currentRoute.query).toEqual({})
    expect(later.disabled).toBe(true)
  })

  it('keeps the filters, time, order and page size in the url', async () => {
    vm.$destroy()
    fetches = []
    const query = {
      keywords: 'load,prices',
      args: 'region=us',
      states: 'failure,error',
      user: 'ann',
      run_id: 'r7',
      time: '20261201T093000Z',
      asc: 'true',
      show: '100',
    }
    router.push({query})
    await open()
    expect(urls()[0]).toContain(API + '?job=load&job=prices&arg=region%3Dus&state=failure'
      + '&state=error&user=ann&run_id=r7&limit=100&until=2026-12-01T09%3A30%3A00.001Z')
    expect(['Keywords', 'Run Args', 'Started by', 'Run', 'Time'].map(name => box(name).value))
      .toEqual(['load prices', 'region=us', 'ann', 'r7', '2026-12-01 09:30:00'])
    expect(picked()).toEqual(['failure', 'error'])
    expect(field('Show').querySelector('#selected').textContent.trim()).toBe('100 batches')
    expect(box('Order').checked).toBe(true)
    await respond(page([batch('b2'), batch('b1')]))
    expect(ids()).toEqual(['b1', 'b2'])
    await click(box('Order'))
    expect(ids()).toEqual(['b2', 'b1'])
    expect(router.currentRoute.query).toEqual(Object.assign({}, query, {asc: undefined}))

    // as the navbar link does
    fetches = []
    router.push({query: {}})
    await flush()
    expect(urls()).toEqual([FIRST])
    expect(box('Keywords').value).toBe('')
    expect(picked().length).toBe(10)

    // as back does, with a time and a page size that can't be used
    router.push({query: {states: 'success', time: '20261399T000000Z', show: '30'}})
    await flush()
    expect(lastUrl()).toBe(API + '?state=success&limit=50')
    expect(picked()).toEqual(['success'])
    expect(field('Show').querySelector('#selected').textContent.trim()).toBe('50 batches')
  })

  it('filters by the user or arg which is clicked', async () => {
    await respond(page([batch('b1')]))
    await click(vm.$el.querySelector('.user'))
    expect(lastUrl()).toBe(API + '?user=someone&limit=50')
    expect(box('Started by').value).toBe('someone')
    const arg = () => vm.$el.querySelector('tbody .run-arg')
    await click(arg())
    expect(lastUrl()).toBe(API + '?arg=date=2026-12-05&user=someone&limit=50')
    expect(box('Run Args').value).toBe('date=2026-12-05')
    expect(arg().classList).toContain('selected')
    expect(router.currentRoute.query).toEqual({user: 'someone', args: 'date=2026-12-05'})
    await click(arg())
    expect(box('Run Args').value).toBe('')
  })

  it('drops rows which stop matching, keeping those pushed off the first page', async () => {
    await type('Keywords', 'load')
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
    expect(notes()).toEqual(['No batches match.'])
  })

  it('moves earlier and later from the rows at the ends of the table, which swap with Order', async () => {
    const at = (id, seconds) => batch(id, {success: 1}, {time: `2026-12-22T18:12:${seconds}+00:00`})
    const press = name => click(Array.from(vm.$el.querySelectorAll('td.note button'))
      .find(button => button.textContent === name))
    await respond(page([at('b2', '20')], true))
    expect(lines()).toEqual(['', 'b2', 'more earlier rowsEarlier'])

    await press('Earlier')
    expect(lastUrl()).toBe(API + '?limit=50&until=2026-12-22T18:12:20.000Z')
    fetches = fetches.slice(-1)
    await respond(page([at('b1', '10')], true))
    expect(lines()).toEqual(['', 'more later rowsLater', 'b1', 'more earlier rowsEarlier'])
    await click(box('Order'))
    expect(lines()).toEqual(['', 'more earlier rowsEarlier', 'b1', 'more later rowsLater'])

    fetches = []
    await press('Later')
    expect(lastUrl()).toBe(API + '?limit=50&since=2026-12-22T18:12:20.000Z&order=asc')
  })

  it('resizes its columns and saves their widths apart from the runs table', async () => {
    const RUNS = 'apsis.runsList.columnWidths'
    const runs = JSON.stringify({job: 500})
    localStorage.setItem(RUNS, runs)
    const cols = () => Array.from(vm.$el.querySelectorAll('col'), col => col.style.width)
    const reopen = async () => {
      vm.$destroy()
      await open()
      // twice the default widths, which fills the box by doubling each
      vm.boxObserver.callback([{contentRect: {width: 1620}}])
      await flush()
    }
    await reopen()
    expect(vm.$el.querySelector('div.runlist').classList).toContain('pane')
    expect(cols()).toEqual(['200px', '480px', '300px', '200px', '440px'])

    vm.$el.querySelector('th.col-job .col-resizer').dispatchEvent(new MouseEvent('mousedown', {clientX: 0}))
    window.dispatchEvent(new MouseEvent('mousemove', {clientX: 60}))
    window.dispatchEvent(new MouseEvent('mouseup'))
    expect(JSON.parse(localStorage.getItem('apsis.batchesList.columnWidths'))).toEqual({job: 285})
    expect(localStorage.getItem(RUNS)).toBe(runs)
    await reopen()
    expect(cols()[1]).toBe('540px')
    localStorage.clear()
  })
})
