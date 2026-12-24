import { countBy } from 'lodash'
import Vue from 'vue'
import router from '@/router'
import store from '@/store.js'

jest.mock('@/websocket.js', () => ({
  Socket: class { open() {} close() {} },
}))

jest.useFakeTimers()

let fetches, vm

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

async function go(path) {
  await router.push(path)
  await flush()
}

// leaves the page for a path no view matches, if not there already
async function leave() {
  await router.push('/none').catch(() => {})
  await flush()
}

// the header line without the tooltip on its time
const header = () => text(find('.subhead')).replace(text(find('.subhead .tooltiptext')), '')

const ok = body => ({ok: true, status: 200, json: async () => body})
const failed = status => ({ok: false, status, text: async () => 'boom'})

function run(run_id, job_id, state, pinned = []) {
  return {run_id, job_id, args: {date: '2026-12-05'}, state, times: {}, pinned}
}

function batch(runs, fields) {
  return ok({
    id: 'b41',
    user: 'someone',
    time: '2026-12-22T18:12:00+00:00',
    run_id: 'r100',
    choice: 'not-succeeded',
    runs,
    counts: countBy(runs, 'state'),
    ...fields,
  })
}

const WAITING = [run('r101', 'prices/load', 'running'), run('r102', 'options/build', 'waiting', ['r101'])]
const FINISHED = [run('r101', 'prices/load', 'success'), run('r102', 'options/build', 'skipped', ['r101'])]

const ROOT = {job_id: 'prices/fetch', args: {date: '2026-12-05'}}
const START_URL = 'http://localhost/api/v1/runs/r100'

// the reply to the read of the run the batch was started from
function startRun(state) {
  const run = {run_id: 'r100', ...ROOT, state, times: {}}
  return ok({runs: {r100: run}})
}

// a downstream tree with one failed instance under the start run
function downstream(rootState) {
  const choice = {included: true, reason: null, parent: null}
  return ok({
    root: {...ROOT, state: rootState, rerun: 'not-succeeded'},
    instances: [{
      job_id: 'prices/load',
      args: ROOT.args,
      state: 'failure',
      parents: [ROOT],
      choices: {'not-succeeded': choice, everything: choice},
    }],
    truncated: false,
    counts: {'not-succeeded': 1, everything: 1},
  })
}

async function openPanel(rootState) {
  await click('.rerun-failed', 'Rerun failed')
  await respond(startRun(rootState))
  await respond(downstream(rootState))
}

const text = el => el.textContent.replace(/\s+/g, ' ').trim()
const find = selector => vm.$el.querySelector(selector)
const all = selector => Array.from(vm.$el.querySelectorAll(selector))
const states = () => all('li .state .name').map(text)
const leftAlone = () => find('.left-alone') && text(find('.left-alone'))
const urls = () => fetches.map(f => f.url)
const errors = () => store.state.errors.errors.map(e => e.message)
const batchUrl = id => 'http://localhost/api/v1/rerun_batches/' + id

async function click(selector, label) {
  all(selector).find(b => text(b) === label).click()
  await flush()
}

beforeEach(async () => {
  await leave()
  store.state.errors.errors = []
  fetches = []
  global.fetch = jest.fn((url, options) => new Promise((resolve, reject) => {
    // the panel's read of what may change is never answered
    if (!url.toString().endsWith('/rerun_changes'))
      fetches.push({url: url.toString(), options, resolve, reject})
  }))
  vm = new Vue({router, render: h => h('router-view')}).$mount()
  await go('/batches/b41')
})

afterEach(async () => {
  await leave()
  vm.$destroy()
})

describe('rerun batch page', () => {
  test('shows the header, counts and the tree from what runs are pinned to', async () => {
    expect(document.title).toBe('b41 - rerun batch - apsis')
    expect(urls()).toEqual([batchUrl('b41')])
    await respond(batch([
      run('r101', 'prices/load', 'success', ['r100']),
      run('r102', 'options/build', 'failure'),
      run('r103', 'options/process', 'skipped', ['r102']),
      run('r104', 'options/report', 'success', ['r99', 'r103', 'r101']),
    ]))

    expect(text(find('.title'))).toBe('Rerun batch b41')
    expect(header()).toBe('reran failed dependents of r100, started 2026-12-22 18:12:00 by someone')
    expect(find('.subhead a').getAttribute('href')).toBe('/runs/r100')
    expect(all('.counts > span').map(text)).toEqual(['2 success', '1 failure', '1 skipped'])
    expect(find('.cancel')).toBe(null)
    const row = li => [parseInt(li.style.paddingLeft) / 24, ...Array.from(li.querySelector('.run-row').children, text)]
    expect(all('li').map(row)).toEqual([
      [0, 'r101', 'prices/load(date=2026-12-05)', 'success'],
      [0, 'r102', 'options/build(date=2026-12-05)', 'failure'],
      [1, 'r103', 'options/process(date=2026-12-05)', 'skipped'],
      [2, 'r104', 'options/report(date=2026-12-05)also waits on r99, r101', 'success'],
    ])
    expect(find('li a').getAttribute('href')).toBe('/runs/r101')
  })

  test('says it reran dependents marked always and leaves out an unknown user', async () => {
    await respond(batch(FINISHED, {choice: 'always', user: null}))
    expect(header()).toBe('reran dependents marked always of r100, started 2026-12-22 18:12:00')
  })

  test('says only that it reran dependents for a choice it does not know', async () => {
    await respond(batch(FINISHED, {choice: 'only-failed', user: null}))
    expect(header()).toBe('reran dependents of r100, started 2026-12-22 18:12:00')
  })

  test('the batch ID stays one path segment of the fetch URLs', async () => {
    await respond(batch(WAITING))
    await go('/batches/..%2Fruns')
    expect(urls()).toEqual([batchUrl('..%2Fruns')])
    await respond(batch(WAITING))
    await click('.cancel', 'Cancel')
    await click('.modal button', 'OK')
    expect(urls()).toEqual([batchUrl('..%2Fruns') + '/cancel'])
  })

  test('reads again every few seconds until every run has finished', async () => {
    // no second read while the first is in flight
    await advance(10000)
    expect(urls()).toEqual([batchUrl('b41')])
    await respond(batch(WAITING))
    expect(states()).toEqual(['running', 'waiting'])

    await advance(2999)
    expect(urls()).toEqual([])
    await advance(1)
    expect(urls()).toEqual([batchUrl('b41')])
    await respond(batch(FINISHED))
    expect(states()).toEqual(['success', 'skipped'])

    await advance(10000)
    expect(urls()).toEqual([])
  })

  test('a failed read shows an error, keeps the last data and reads again', async () => {
    // also before there's any data
    await respond(failed(502))
    await advance(3000)
    await respond(batch(WAITING))
    await advance(3000)
    await respond(failed(500))
    expect(errors()).toEqual([`fetch ${batchUrl('b41')} 502 boom`, `fetch ${batchUrl('b41')} 500 boom`])
    expect(states()).toEqual(['running', 'waiting'])

    await advance(3000)
    fetches.shift().reject(new Error('offline'))
    await flush()
    expect(errors()[2]).toBe(`fetch ${batchUrl('b41')} Error: offline`)

    await advance(3000)
    expect(urls()).toEqual([batchUrl('b41')])
  })

  test('stops reading once the page is left', async () => {
    await respond(batch(WAITING))
    await leave()
    await advance(10000)
    expect(urls()).toEqual([])

    // left with a read in flight
    await go('/batches/b41')
    await leave()
    fetches.shift().reject(new Error('offline'))
    await advance(10000)
    expect(urls()).toEqual([])
    expect(errors()).toEqual([])
  })

  test('moving to another batch drops what was read for the last one', async () => {
    await respond(batch(WAITING))
    await go('/batches/b42')
    await go('/batches/b43')
    expect(urls()).toEqual([batchUrl('b42'), batchUrl('b43')])
    await respond(batch(WAITING, {id: 'b42'}))
    expect(all('li')).toEqual([])
    await respond(batch(FINISHED, {id: 'b43'}))
    expect(text(find('.title'))).toBe('Rerun batch b43')
    expect(states()).toEqual(['success', 'skipped'])
    await advance(10000)
    expect(urls()).toEqual([])
  })

  test('cancel asks to confirm, then shows the runs it skipped', async () => {
    const runs = [run('r101', 'prices/load', 'scheduled'), run('r102', 'options/build', 'waiting', ['r101'])]
    await respond(batch(runs))

    await click('.cancel', 'Cancel')
    expect(text(find('.modal .message'))).toBe('Skip the scheduled and waiting runs of rerun batch b41?')
    await click('.modal button', 'Cancel')
    expect(find('.modal')).toBe(null)
    expect(urls()).toEqual([])

    await click('.cancel', 'Cancel')
    await click('.modal button', 'OK')
    expect(find('.modal')).toBe(null)
    expect(urls()).toEqual([batchUrl('b41') + '/cancel'])
    expect(fetches[0].options).toEqual({method: 'POST'})
    await respond(ok({run_ids: ['r101', 'r102']}))
    // reads again without waiting
    expect(urls()).toEqual([batchUrl('b41')])
    await respond(batch(runs.map(r => ({...r, state: 'skipped'}))))

    expect(text(find('.skipped'))).toBe('Skipped 2 runs.')
    expect(states()).toEqual(['skipped', 'skipped'])
    expect(find('.cancel')).toBe(null)
  })

  test('there is nothing to cancel when the unfinished runs are all running', async () => {
    await respond(batch([run('r101', 'prices/load', 'success'), run('r102', 'options/build', 'running')]))
    expect(find('.cancel')).toBe(null)
  })

  test('cancel is disabled while a cancel is in flight', async () => {
    await respond(batch(WAITING))
    await click('.cancel', 'Cancel')
    await click('.modal button', 'OK')
    expect(find('.cancel').disabled).toBe(true)
    const first = fetches.shift()

    // another batch starts over
    await go('/batches/b42')
    await respond(batch(WAITING, {id: 'b42'}))
    expect(find('.cancel').disabled).toBe(false)
    await click('.cancel', 'Cancel')
    await click('.modal button', 'OK')

    // the last batch's cancel settling leaves it disabled
    first.resolve(failed(500))
    await flush()
    expect(find('.cancel').disabled).toBe(true)
    await respond(failed(500))
    expect(find('.cancel').disabled).toBe(false)
  })

  test('moving to another batch closes the cancel modal and drops the skipped message', async () => {
    await respond(batch(WAITING))
    await click('.cancel', 'Cancel')
    await click('.modal button', 'OK')
    await respond(ok({run_ids: ['r102']}))
    await respond(batch(WAITING))
    await click('.cancel', 'Cancel')
    expect(find('.skipped')).not.toBe(null)
    expect(find('.modal')).not.toBe(null)

    await go('/batches/b42')
    await respond(batch(WAITING, {id: 'b42'}))
    expect(find('.skipped')).toBe(null)
    expect(find('.modal')).toBe(null)
  })

  test('cancel during a read reads again once that read is done', async () => {
    await respond(batch(WAITING))
    await advance(3000)
    await click('.cancel', 'Cancel')
    await click('.modal button', 'OK')
    const read = fetches.shift()
    await respond(ok({run_ids: ['r102']}))
    expect(urls()).toEqual([])

    read.resolve(batch(WAITING))
    await flush()
    expect(urls()).toEqual([batchUrl('b41')])
    await respond(batch(FINISHED))
    expect(text(find('.skipped'))).toBe('Skipped 1 run.')
    expect(states()).toEqual(['success', 'skipped'])
    await advance(10000)
    expect(urls()).toEqual([])
  })

  test('a failed cancel shows an error', async () => {
    await respond(batch(WAITING))
    await click('.cancel', 'Cancel')
    await click('.modal button', 'OK')
    await respond(failed(500))
    await click('.cancel', 'Cancel')
    await click('.modal button', 'OK')
    fetches.shift().reject(new Error('offline'))
    await flush()

    const url = batchUrl('b41') + '/cancel'
    expect(errors()).toEqual([`fetch ${url} 500 boom`, `fetch ${url} Error: offline`])
    expect(find('.skipped')).toBe(null)
  })

  test('a cancel reply for a batch the page has left is ignored', async () => {
    await respond(batch(WAITING))
    await click('.cancel', 'Cancel')
    await click('.modal button', 'OK')
    await go('/batches/b42')
    await respond(ok({run_ids: ['r102']}))
    expect(urls()).toEqual([batchUrl('b42')])
    await respond(batch(WAITING, {id: 'b42'}))
    expect(find('.skipped')).toBe(null)
    expect(urls()).toEqual([])
  })

  test('offers rerun failed only once every run has finished and not all succeeded', async () => {
    await respond(batch([run('r101', 'prices/load', 'failure'), run('r102', 'options/build', 'running')]))
    expect(find('.rerun-failed')).toBe(null)
    await advance(3000)
    await respond(batch(FINISHED))
    expect(find('.rerun-failed')).not.toBe(null)

    await go('/batches/b42')
    await respond(batch([run('r101', 'prices/load', 'success')], {id: 'b42'}))
    expect(find('.rerun-failed')).toBe(null)
  })

  test('the last run of each instance decides whether rerun failed shows', async () => {
    // fixed by its retry
    await respond(batch([run('r101', 'prices/load', 'failure'), run('r102', 'prices/load', 'success')]))
    expect(find('.rerun-failed')).toBe(null)

    await go('/batches/b42')
    await respond(batch(
      [run('r101', 'prices/load', 'success'), run('r102', 'prices/load', 'failure')], {id: 'b42'}))
    expect(find('.rerun-failed')).not.toBe(null)
  })

  for (const [how, earlier, state, rerunRoot, submit] of [
    ['failed', 'success', 'failure', true, 'Rerun 2'],
    ['succeeded', 'failure', 'success', false, 'Rerun 1'],
  ])
    test(`rerun failed opens on the batch's own run of a start instance that ${how}`, async () => {
      await respond(batch([
        run('r101', ROOT.job_id, earlier),
        run('r102', ROOT.job_id, state),
        run('r103', 'prices/load', 'failure'),
      ]))
      await click('.rerun-failed', 'Rerun failed')
      expect(urls()).toEqual([START_URL])
      await respond(startRun('success'))
      expect(urls()).toEqual(['http://localhost/api/v1/runs/r102/downstream'])
      await respond(downstream('success'))

      expect(text(find('#rerun-panel-title'))).toBe('Rerun r102')
      expect(find('.downstream input').checked).toBe(true)
      expect(find('input[value="not-succeeded"]').checked).toBe(true)
      expect(find('input.root').checked).toBe(rerunRoot)
      expect(text(find('.submit'))).toBe(submit)

      // the panel doesn't start the batch reads again
      await advance(10000)
      expect(urls()).toEqual([])
    })

  for (const [how, state, checked, disabled] of [
    ['unticked if that run succeeded', 'success', false, false],
    ['ticked and locked if it did not', 'failure', true, true],
  ])
    test(`a batch without the start instance opens on the start run, ${how}`, async () => {
      const otherArgs = {...run('r101', ROOT.job_id, 'failure'), args: {date: '2026-12-04'}}
      await respond(batch([otherArgs, run('r102', 'prices/load', 'failure')]))
      await openPanel(state)

      expect(text(find('#rerun-panel-title'))).toBe('Rerun r100')
      expect([find('input.root').checked, find('input.root').disabled]).toEqual([checked, disabled])
    })

  test('a panel asked to start unticked cannot send without the tree', async () => {
    await respond(batch(FINISHED))
    await click('.rerun-failed', 'Rerun failed')
    await respond(startRun('failure'))
    expect(find('.submit').disabled).toBe(true)
    await respond(failed(500))
    expect(find('.submit').disabled).toBe(true)
    expect(text(find('.rerun-panel .error-message'))).toBe('Couldn\'t read the dependents.')
  })

  test('a tree with no dependents is a plain rerun also from rerun failed', async () => {
    await respond(batch(FINISHED))
    await click('.rerun-failed', 'Rerun failed')
    await respond(startRun('failure'))
    await respond(ok({root: {...ROOT, state: 'failure'}, instances: [], truncated: false, counts: {}}))
    find('.submit').click()
    await flush()
    expect(fetches[0].options).toEqual({method: 'POST'})
  })

  test('escape in the filter box of the page leaves the panel open', async () => {
    // keys only reach the panel from a page in the document
    document.body.appendChild(vm.$el)
    await respond(batch(FINISHED))
    await openPanel('success')
    find('.tree .controls input')
      .dispatchEvent(new KeyboardEvent('keydown', {key: 'Escape', bubbles: true}))
    await flush()
    expect(find('.rerun-panel')).not.toBe(null)
    document.body.innerHTML = ''
  })

  test('a second click on rerun failed does not read the run again', async () => {
    await respond(batch(FINISHED))
    find('.rerun-failed').click()
    find('.rerun-failed').click()
    await flush()
    expect(urls()).toEqual([START_URL])

    await respond(startRun('success'))
    await respond(downstream('success'))
    await click('.rerun-failed', 'Rerun failed')
    expect(urls()).toEqual([])

    await click('.rerun-panel button', 'Cancel')
    expect(find('.rerun-panel')).toBe(null)
    await click('.rerun-failed', 'Rerun failed')
    expect(urls()).toEqual([START_URL])
  })

  test('a failed run read shows an error and can be tried again', async () => {
    await respond(batch(FINISHED))
    await click('.rerun-failed', 'Rerun failed')
    await respond(failed(500))
    await click('.rerun-failed', 'Rerun failed')
    fetches.shift().reject(new Error('offline'))
    await flush()

    expect(errors()).toEqual([`fetch ${START_URL} 500 boom`, `fetch ${START_URL} Error: offline`])
    expect(find('.rerun-panel')).toBe(null)
    await click('.rerun-failed', 'Rerun failed')
    expect(urls()).toEqual([START_URL])
  })

  for (const [count, query, line] of [
    [0, '', null],
    [1, '?changed=1', '1 instance was left alone since it changed.'],
    [3, '?changed=3', '3 instances were left alone since they changed.'],
  ])
    test(`sending from the panel goes to the page of the new batch, with ${count} changed`, async () => {
      await respond(batch(FINISHED))
      await openPanel('success')
      find('.submit').click()
      await flush()
      const changed = Array(count).fill(ROOT)
      await respond(ok({show_run_id: 'r201', rerun_batch: {id: 'b42', run_ids: ['r201'], changed}}))

      expect(router.currentRoute.fullPath).toBe('/batches/b42' + query)
      expect(find('.rerun-panel')).toBe(null)
      // api urls keep the query of the page
      expect(urls()).toEqual([batchUrl('b42') + query])
      await respond(batch(WAITING, {id: 'b42'}))
      expect(text(find('.title'))).toBe('Rerun batch b42')
      expect(states()).toEqual(['running', 'waiting'])
      expect(leftAlone()).toBe(line)

      await go('/batches/b43')
      await respond(batch(WAITING, {id: 'b43'}))
      expect(leftAlone()).toBe(null)
    })

  test('only a whole number above zero in the query says instances were left alone', async () => {
    // opened straight from the url, as after a reload
    await leave()
    fetches = []
    await go('/batches/b41?changed=2')
    await respond(batch(FINISHED))
    expect(leftAlone()).toBe('2 instances were left alone since they changed.')

    for (const query of ['', '=0', '=-1', '=1.5', '=2x', '=1&changed=2']) {
      await go('/batches/b41?changed' + query)
      expect([query, leftAlone()]).toEqual([query, null])
    }
  })

  test('moving to another batch drops the panel and a run read in flight', async () => {
    await respond(batch(FINISHED))
    await openPanel('success')
    await go('/batches/b42')
    expect(find('.rerun-panel')).toBe(null)

    await respond(batch(FINISHED, {id: 'b42'}))
    await click('.rerun-failed', 'Rerun failed')
    const read = fetches.shift()
    await go('/batches/b43')
    await respond(batch(FINISHED, {id: 'b43'}))
    read.resolve(startRun('success'))
    await flush()
    expect(find('.rerun-panel')).toBe(null)
    expect(urls()).toEqual([])
  })

  test('an unknown batch is not found', async () => {
    await respond(failed(404))
    expect(text(vm.$el)).toBe('No such rerun batch.')
    expect(errors()).toEqual([])
    await advance(10000)
    expect(urls()).toEqual([])
  })
})
