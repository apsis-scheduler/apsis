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

const ROOT = {job_id: 'prices/fetch', args: {date: '2026-12-05'}}
const START_URL = 'http://localhost/api/v1/runs/r100'

function run(run_id, job_id, state, pinned = []) {
  return {run_id, job_id, args: {date: '2026-12-05'}, state, times: {}, pinned}
}

// a time with a plus, which a url must keep
const AS_OF = '2026-12-22T18:13:00+00:00'

function batch(runs, fields) {
  return ok({
    id: 'b41',
    user: 'someone',
    time: '2026-12-22T18:12:00+00:00',
    run_id: 'r100',
    ...ROOT,
    choice: 'not-succeeded',
    planned: runs.length,
    creating: false,
    changed: [],
    runs,
    counts: countBy(runs, 'state'),
    as_of: AS_OF,
    ...fields,
  })
}

const WAITING = [run('r101', 'prices/load', 'running'), run('r102', 'options/build', 'waiting', ['r101'])]
const FINISHED = [run('r101', 'prices/load', 'success'), run('r102', 'options/build', 'skipped', ['r101'])]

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
      run_id: 'r9',
    }],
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
const line = selector => find(selector) && text(find(selector))
const urls = () => fetches.map(f => f.url)
const errors = () => store.state.errors.errors.map(e => e.message)
const batchUrl = id => 'http://localhost/api/v1/rerun_batches/' + id
const sinceUrl = (id, as_of = AS_OF) => batchUrl(id) + '?since=' + encodeURIComponent(as_of)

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
    const row = li => [parseInt(li.querySelector('.indent').style.width) / 24, ...Array.from(li.querySelector('.run-row').children, text)]
    expect(all('li').map(row)).toEqual([
      [0, 'r101', 'prices/load(date=2026-12-05)', 'success'],
      [0, 'r102', 'options/build(date=2026-12-05)', 'failure'],
      [1, 'r103', 'options/process(date=2026-12-05)', 'skipped'],
      [2, 'r104', 'options/report(date=2026-12-05)', 'success'],
    ])
    expect(find('li a').getAttribute('href')).toBe('/runs/r101')
  })

  test('says it reran dependents for a choice it has no words for and leaves out an unknown user', async () => {
    await respond(batch(FINISHED, {choice: 'always', user: null}))
    expect(header()).toBe('reran dependents of r100, started 2026-12-22 18:12:00')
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
    expect(urls()).toEqual([sinceUrl('b41')])
    await respond(batch(FINISHED))
    expect(states()).toEqual(['success', 'skipped'])

    await advance(10000)
    expect(urls()).toEqual([])
  })

  test('a read that brings nothing new does not draw the tree again', async () => {
    await respond(batch(WAITING))
    const tree = find('.tree').__vue__
    const rows = tree.rows
    await advance(3000)
    await respond(batch([], {counts: countBy(WAITING, 'state'), planned: 2, as_of: 'later'}))
    expect(tree.rows).toBe(rows)

    // only a field the page does not count by differs
    await advance(3000)
    await respond(batch([WAITING[0], {...WAITING[1], args: {date: '2026-12-06'}}]))
    expect(all('li .job').map(text)[1]).toBe('options/build(date=2026-12-06)')
  })

  test('a failed read shows an error, keeps the last data and reads again', async () => {
    // also before there's any data
    await respond(failed(502))
    await advance(3000)
    await respond(batch(WAITING))
    await advance(3000)
    await respond(failed(500))
    expect(errors()).toEqual([`fetch ${batchUrl('b41')} 502 boom`, `fetch ${sinceUrl('b41')} 500 boom`])
    expect(states()).toEqual(['running', 'waiting'])

    await advance(3000)
    fetches.shift().reject(new Error('offline'))
    await flush()
    expect(errors()[2]).toBe(`fetch ${sinceUrl('b41')} Error: offline`)

    await advance(3000)
    expect(urls()).toEqual([sinceUrl('b41')])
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
    // reads again without waiting, and the timer of the last read is dropped
    await advance(3000)
    expect(urls()).toEqual([sinceUrl('b41')])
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

    // the last batch's cancel settling is ignored and leaves it disabled
    first.resolve(ok({run_ids: ['r102']}))
    await flush()
    expect(find('.skipped')).toBe(null)
    expect(find('.cancel').disabled).toBe(true)
    await respond(failed(500))
    expect(find('.cancel').disabled).toBe(false)
  })

  test('a cancel during a read leaves no read going once the page is left', async () => {
    await respond(batch(WAITING))
    await advance(3000)
    await click('.cancel', 'Cancel')
    await click('.modal button', 'OK')
    const read = fetches.shift()
    await respond(ok({run_ids: ['r102']}))
    read.resolve(batch(WAITING))
    await flush()
    await respond(batch(WAITING))
    await leave()
    await advance(10000)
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
      // the start run isn't read, which may be archived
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

  test('a batch without the job reads the start run to find its own run', async () => {
    await respond(batch([run('r101', ROOT.job_id, 'failure')], {job_id: undefined, args: undefined}))
    await click('.rerun-failed', 'Rerun failed')
    await respond(startRun('success'))
    expect(urls()).toEqual(['http://localhost/api/v1/runs/r101/downstream'])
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
    await respond(ok({root: {...ROOT, state: 'failure'}, instances: [], counts: {}}))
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

  test('rerun failed reads the run once and opens the panel again once closed', async () => {
    await respond(batch(FINISHED))
    // the second click lands before the run is read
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

  test('sending from the panel goes to the page of the new batch', async () => {
    await respond(batch(FINISHED))
    await openPanel('success')
    find('.submit').click()
    await flush()
    await respond(ok({show_run_id: 'r201', rerun_batch: {id: 'b42', planned: 2, creating: true}}))

    expect(router.currentRoute.fullPath).toBe('/batches/b42')
    expect(find('.rerun-panel')).toBe(null)
    expect(urls()).toEqual([batchUrl('b42')])
  })

  test('moving to another batch drops what was shown and the replies in flight', async () => {
    await respond(batch(WAITING))
    await click('.cancel', 'Cancel')
    await click('.modal button', 'OK')
    await respond(ok({run_ids: ['r102']}))
    await respond(batch(FINISHED))
    await openPanel('success')
    expect([find('.skipped'), find('.rerun-panel')]).not.toContain(null)
    await go('/batches/b42')
    expect([find('.skipped'), find('.rerun-panel')]).toEqual([null, null])

    // a run read in flight
    await respond(batch(FINISHED, {id: 'b42'}))
    await click('.rerun-failed', 'Rerun failed')
    const read = fetches.shift()
    await go('/batches/b43')
    read.resolve(startRun('success'))
    await respond(batch(WAITING, {id: 'b43'}))
    expect(find('.rerun-panel')).toBe(null)

    // an open cancel modal and a batch read in flight
    await advance(3000)
    await click('.cancel', 'Cancel')
    await go('/batches/b44')
    await respond(batch(WAITING, {id: 'b43'}))
    expect([find('.modal'), find('li')]).toEqual([null, null])
    await respond(batch(FINISHED, {id: 'b44'}))
    expect(states()).toEqual(['success', 'skipped'])
    await advance(10000)
    expect(urls()).toEqual([])
  })

  test('a failed cancel and a failed run read show errors and can be tried again', async () => {
    await respond(batch(WAITING))
    await click('.cancel', 'Cancel')
    await click('.modal button', 'OK')
    await respond(failed(500))
    expect(find('.skipped')).toBe(null)
    await advance(3000)
    await respond(batch(FINISHED))
    await click('.rerun-failed', 'Rerun failed')
    await respond(failed(404))
    expect(errors()).toEqual([`fetch ${batchUrl('b41')}/cancel 500 boom`, `fetch ${START_URL} 404 boom`])
    expect(find('.rerun-panel')).toBe(null)
    await click('.rerun-failed', 'Rerun failed')
    expect(urls()).toEqual([START_URL])
  })

  test('a later read brings the runs that changed, which merge in by run id', async () => {
    await respond(batch(WAITING))
    await advance(3000)
    const added = run('r103', 'options/report', 'waiting', ['r102'])
    const changed = {...WAITING[0], state: 'success'}
    await respond(batch([changed, added], {counts: {success: 1, waiting: 2}, as_of: 'later'}))

    expect(all('li a.run-link').map(text)).toEqual(['r101', 'r102', 'r103'])
    expect(states()).toEqual(['success', 'waiting', 'waiting'])
    expect(all('.counts > span').map(text)).toEqual(['2 waiting', '1 success'])
    await advance(3000)
    expect(urls()).toEqual([sinceUrl('b41', 'later')])
  })

  test('a late reply to an older read does not bring back older states', async () => {
    await respond(batch(WAITING))
    await advance(3000)
    const older = fetches.shift()
    await click('.cancel', 'Cancel')
    await click('.modal button', 'OK')
    await respond(ok({run_ids: ['r102']}))
    await respond(batch(FINISHED))
    older.resolve(batch(WAITING))
    await flush()

    expect(states()).toEqual(['success', 'skipped'])
    await advance(10000)
    expect(urls()).toEqual([])
  })

  test('says how many runs exist while the batch is being created, and reads until it is', async () => {
    const first = {...FINISHED[0], state: 'failure'}
    // a retry is another run of the same planned instance
    const retry = run('r103', 'prices/load', 'success')
    await respond(batch([first, retry], {planned: 2, creating: true, changed: undefined}))
    expect(line('.creating')).toBe('Creating runs, 1 of 2 so far.')
    expect(header()).toContain('rerunning failed dependents of r100')
    // the server refuses a cancel until the batch is created
    expect([find('.cancel'), find('.rerun-failed')]).toEqual([null, null])

    await advance(3000)
    await respond(batch([WAITING[1]], {planned: 2, counts: {waiting: 2}}))
    expect(line('.creating')).toBe(null)
    expect(find('.cancel')).not.toBe(null)

    await advance(3000)
    await respond(batch(FINISHED))
    expect(states()).toEqual(['success', 'skipped', 'success'])
    await advance(10000)
    expect(urls()).toEqual([])
  })

  test('says how many dependents were left alone, naming their jobs on hover', async () => {
    const lines = () => all('.left-alone .tooltiptext > div').map(text)
    // a batch from an older server has no planned or changed
    await respond(batch(FINISHED, {planned: undefined, changed: undefined}))
    expect(['.creating', '.interrupted', '.left-alone'].map(find)).toEqual([null, null, null])

    await go('/batches/b42')
    await respond(batch(FINISHED, {id: 'b42', changed: [ROOT]}))
    expect(text(find('.left-alone .job-names > div'))).toBe('1 dependent was left alone since it changed.')
    expect(lines()).toEqual(['prices/fetch'])

    // ten jobs, the first with two instances
    const jobs = Array.from({length: 10}, (_, i) => 'prices/feed_' + i)
    const changed = [{job_id: jobs[0], args: {}}, ...jobs.map(job_id => ({job_id, args: ROOT.args}))]
    await go('/batches/b43')
    await respond(batch(FINISHED, {id: 'b43', changed}))
    const summary = '11 dependents were left alone since they changed.'
    const shown = [...jobs.slice(0, 8), 'and 2 more']
    expect(text(find('.left-alone .job-names > div'))).toBe(summary)
    expect(lines()).toEqual(shown)
    expect(find('.left-alone .job-names').getAttribute('aria-label')).toBe(summary + ', ' + shown.join(', '))
  })

  test('says Apsis stopped while creating a batch that was cut off', async () => {
    const runs = [...FINISHED, run('r103', 'prices/load', 'success')]
    await respond(batch(runs, {planned: 5, changed: undefined, interrupted: true}))
    expect(line('.interrupted'))
      .toBe('Apsis stopped while creating this batch. 2 of 5 planned runs exist.')
    await advance(10000)
    expect(urls()).toEqual([])
  })

  test('a batch gone after it loaded is not found and not read again', async () => {
    await respond(batch(WAITING))
    await advance(3000)
    await respond(failed(404))
    expect(text(vm.$el)).toBe('No such rerun batch.')
    expect(errors()).toEqual([])
    await advance(10000)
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
