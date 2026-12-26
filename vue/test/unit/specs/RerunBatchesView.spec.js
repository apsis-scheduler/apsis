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
const failed = {ok: false, status: 500, text: async () => 'boom'}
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
  const errors = () => store.state.errors.errors.map(e => e.message)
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
    expect(urls()).toEqual([API])
    expect(vm.$el.textContent).toContain('Loading batches.')
    await respond(page([
      batch('b50', {error: 1}, {job_id: 'prices/start', args: {date: '2026-12-04'}}),
      batch('b9'),
    ]))

    expect(rows(vm)).toEqual([
      ['b50', 'prices/start date=2026-12-04', '2026-12-22 18:12:00', 'someone', '1 error'],
      ['b9', 'prices/load date=2026-12-05', '2026-12-22 18:12:00', 'someone', '2 success'],
    ])
    const link = vm.$el.querySelector('tbody a')
    expect(JSON.parse(link.getAttribute('data-to'))).toEqual({name: 'rerun-batch', params: {batch_id: 'b50'}})
    expect(button()).toBe(null)
  })

  it('says when there are no batches', async () => {
    await respond(page([]))
    expect(vm.$el.textContent).toContain('No rerun batches.')
    expect(vm.$el.querySelector('table')).toBe(null)
  })

  it('reads the first page again, sooner while a batch on it is being created or unfinished', async () => {
    await respond(page([batch('b3', {success: 1}, {creating: true}), batch('b2')], true))
    await click(button())
    // an unfinished batch on an older page
    await respond(page([batch('b1', {running: 1})]))

    await advance(2999)
    expect(urls()).toEqual([])
    await advance(1)
    expect(urls()).toEqual([API])
    // a new batch pushes b2 off the first page
    await respond(page([batch('b4', {success: 1, waiting: 1}), batch('b3')], true))
    expect(rows(vm).map(cells => [cells[0], cells[4]])).toEqual(
      [['b4', '1 waiting1 success'], ['b3', '2 success'], ['b2', '2 success'], ['b1', '1 running']])
    expect(button()).toBe(null)

    await advance(3000)
    await respond(page([batch('b4'), batch('b3')], true))
    await advance(14999)
    expect(urls()).toEqual([])
    await advance(1)
    expect(urls()).toEqual([API])
    // a batch someone else started
    await respond(page([batch('b5', {running: 1}), batch('b4')], true))
    expect(ids()).toEqual(['b5', 'b4', 'b3', 'b2', 'b1'])
    await advance(3000)
    expect(urls()).toEqual([API])
  })

  it('shows why a read failed, keeps the rows and reads again', async () => {
    await respond(failed)
    expect(vm.$el.textContent).toContain('Loading batches.')
    await advance(3000)
    await respond(page([batch('b1', {waiting: 1})]))
    await advance(3000)
    fetches.shift().reject(new Error('offline'))
    await flush()

    expect(errors()).toEqual([`fetch ${API} 500 boom`, `fetch ${API} Error: offline`])
    expect(ids()).toEqual(['b1'])
    await advance(3000)
    expect(urls()).toEqual([API])
  })

  it('stops reading once the page is left', async () => {
    await respond(page([batch('b1', {waiting: 1})]))
    vm.$destroy()
    await advance(10000)
    expect(urls()).toEqual([])

    // left with a read in flight
    await open()
    vm.$destroy()
    await respond(page([batch('b1', {waiting: 1})]))
    await advance(10000)
    expect(urls()).toEqual([])
  })

  it('keeps the batches whose job id has every word typed', async () => {
    await respond(page([batch('b50', {success: 2}, {job_id: 'prices/start'}), batch('b9')]))

    await search('PRI sta')
    expect(ids()).toEqual(['b50'])

    await search('load start')
    expect(vm.$el.textContent).toContain('No batches match.')
    expect(vm.$el.textContent).not.toContain('Older batches')
    expect(vm.$el.querySelector('table')).toBe(null)

    await search('')
    expect(ids()).toEqual(['b50', 'b9'])
  })

  it('keeps the batches with every clicked arg until it is clicked again', async () => {
    const dated = (id, date, region) => batch(id, {success: 1}, {args: {date, region}})
    await respond(page([
      dated('b3', '2026-12-05', 'eu'),
      dated('b2', '2026-12-04', 'us'),
      dated('b1', '2026-12-05', 'us'),
    ]))

    const argsOf = (id, selector = '.run-arg') => {
      const row = Array.from(vm.$el.querySelectorAll('tbody tr'))
        .find(tr => tr.querySelector('a').textContent.trim() === id)
      return Array.from(row.querySelectorAll(selector))
    }
    const pick = (id, text) => click(argsOf(id).find(el => el.textContent === text))
    const selected = id => argsOf(id, '.run-arg.selected').map(el => el.textContent)

    await pick('b2', 'region=us')
    expect(ids()).toEqual(['b2', 'b1'])

    await pick('b1', 'date=2026-12-05')
    expect(ids()).toEqual(['b1'])
    expect(selected('b1')).toEqual(['date=2026-12-05', 'region=us'])

    await pick('b1', 'region=us')
    expect(ids()).toEqual(['b3', 'b1'])
    expect(selected('b1')).toEqual(['date=2026-12-05'])

    await pick('b1', 'date=2026-12-05')
    expect(ids()).toEqual(['b3', 'b2', 'b1'])
  })

  it('starts from the filters in the url and keeps them there as they change', async () => {
    const of = (id, job_id, region) => batch(id, {success: 1}, {job_id, args: {region}})
    vm.$destroy()
    fetches = []
    router.push({query: {keywords: 'prices,start', args: 'region=us'}})
    // the query of the page stays out of the read
    window.history.replaceState(null, '', '/batches?keywords=prices,start')
    const replace = jest.spyOn(router, 'replace')
    await open()
    window.history.replaceState(null, '', '/')
    expect(urls()).toEqual([API])
    await respond(page([
      of('b3', 'prices/start', 'eu'), of('b2', 'prices/start', 'us'), of('b1', 'prices/load', 'us'),
    ]))
    const input = vm.$el.querySelector('input')
    expect(input.value).toBe('prices start')
    expect(ids()).toEqual(['b2'])

    await click(vm.$el.querySelector('.run-arg.selected'))
    await search(' load ')
    expect(input.value).toBe(' load ')
    await click(vm.$el.querySelector('tbody .run-arg'))
    await search('')
    await click(vm.$el.querySelector('.run-arg.selected'))

    // as the navbar link and back do
    router.push({query: {keywords: 'start', args: 'region=eu'}})
    await flush()
    expect([input.value, ids()]).toEqual(['start', ['b3']])

    expect(replace.mock.calls.map(([to]) => to.query)).toEqual([
      {keywords: 'prices,start'},
      {keywords: 'load'},
      {keywords: 'load', args: 'region=us'},
      {args: 'region=us'},
      {},
    ])
  })

  it('shows the args filtered by with no row to show, and says older batches are not loaded', async () => {
    vm.$destroy()
    fetches = []
    router.push({query: {args: 'date=2034-02-01'}})
    await open()
    await respond(page([batch('b9')], true))
    expect(vm.$el.textContent).toContain('No batches match. Older batches are not loaded yet.')
    expect(button()).not.toBe(null)

    await click(vm.$el.querySelector('.run-arg.selected'))
    expect(ids()).toEqual(['b9'])
    expect(vm.$el.querySelector('.filters .run-arg')).toBe(null)
  })

  describe('Show older', () => {
    const before = id => API + '?before=' + id
    const start = id => batch(id, {failure: 2}, {job_id: 'prices/start'})

    it('reads below the last row until there are no more', async () => {
      await respond(page([start('b90'), start('b50')], true))

      await click(button())
      expect([button().textContent.trim(), button().disabled]).toEqual(['Loading...', true])
      expect(urls()).toEqual([before('b50')])
      await respond(page([start('b30'), start('b20')], true))
      expect(ids()).toEqual(['b90', 'b50', 'b30', 'b20'])
      expect([button().textContent.trim(), button().disabled]).toEqual(['Show older', false])

      await click(button())
      expect(urls()).toEqual([before('b20')])
      await respond(page([start('b10')]))
      expect(ids()).toEqual(['b90', 'b50', 'b30', 'b20', 'b10'])
      expect(button()).toBe(null)
    })

    it('reads on past the batches filtered out until one passes or there are no more', async () => {
      await respond(page([start('b40')], true))
      await search('load')

      await click(button())
      await respond(page([start('b30')], true))
      await respond(page([batch('b20')], true))
      expect(ids()).toEqual(['b20'])
      expect(urls()).toEqual([])

      await click(button())
      await respond(page([start('b10')], true))
      expect(urls()).toEqual([before('b10')])
      await respond(page([start('b5')]))
      expect(ids()).toEqual(['b20'])
      expect(button()).toBe(null)

      // leaving the page while a page is being read ends the reading
      vm.$destroy()
      fetches = []
      await open()
      await respond(page([start('b40')], true))
      await click(button())
      vm.$destroy()
      await respond(page([start('b30')], true))
      expect(urls()).toEqual([])
    })

    it('shows why it failed and can be clicked again', async () => {
      await respond(page([start('b40')], true))

      await click(button())
      await respond(failed)
      await click(button())
      fetches.shift().reject(new Error('offline'))
      await flush()

      expect(errors()).toEqual(
        [`fetch ${before('b40')} 500 boom`, `fetch ${before('b40')} Error: offline`])
      expect([button().textContent.trim(), button().disabled]).toEqual(['Show older', false])
    })
  })
})
