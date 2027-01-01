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

const ok = body => ({ok: true, status: 200, json: async () => body})
const failed = status => ({ok: false, status, text: async () => 'boom'})

const ROOT = {job_id: 'prices/fetch', args: {date: '2026-12-05'}}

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
    await respond(batch([
      run('r101', 'prices/load', 'success', ['r100']),
      run('r102', 'options/build', 'failure'),
      run('r103', 'options/process', 'skipped', ['r102']),
    ]))

    expect(text(find('.title'))).toBe('Rerun batch b41')
    expect(text(find('.subhead'))).toContain('reran failed dependents of r100')
    expect(all('.counts > span').map(text)).toEqual(['1 success', '1 failure', '1 skipped'])
    const row = li => [parseInt(li.querySelector('.indent').style.width) / 24, ...Array.from(li.querySelector('.run-row').children, text)]
    expect(all('li').map(row)).toEqual([
      [0, 'r101', 'prices/load(date=2026-12-05)', 'success'],
      [0, 'r102', 'options/build(date=2026-12-05)', 'failure'],
      [1, 'r103', 'options/process(date=2026-12-05)', 'skipped'],
    ])
    expect(find('li a').getAttribute('href')).toBe('/runs/r101')
  })

  test('reads again until every run has finished, merging the runs that changed', async () => {
    await respond(batch(WAITING))
    await advance(3000)
    expect(urls()).toEqual([sinceUrl('b41')])
    await respond(batch([{...WAITING[1], state: 'success'}], {counts: {running: 1, success: 1}}))
    expect(states()).toEqual(['running', 'success'])
    await advance(3000)
    await respond(batch(FINISHED))
    await advance(10000)
    expect(urls()).toEqual([])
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
  })

  test('cancel asks to confirm, then says how many runs it skipped', async () => {
    await respond(batch(WAITING))
    await click('.cancel', 'Cancel')
    expect(text(find('.modal .message'))).toBe('Skip the scheduled and waiting runs of rerun batch b41?')
    await click('.modal button', 'Cancel')
    expect(urls()).toEqual([])
    await click('.cancel', 'Cancel')
    await click('.modal button', 'OK')
    expect(urls()).toEqual([batchUrl('b41') + '/cancel'])
    await respond(ok({run_ids: ['r102']}))
    expect(text(find('.skipped'))).toBe('Skipped 1 run.')
  })

  test('rerun failed opens the panel on the batch\'s own run of the start instance', async () => {
    await respond(batch([run('r102', ROOT.job_id, 'failure')]))
    await click('.rerun-failed', 'Rerun failed')
    await respond(downstream('success'))
    expect(text(find('#rerun-panel-title'))).toBe('Rerun r102')
    expect([find('.downstream input').checked, find('input.root').checked]).toEqual([true, true])

    await click('.rerun-panel button', 'Cancel')
    expect(find('.rerun-panel')).toBe(null)
  })

  test('rerun failed reads the start run for a batch without its instance', async () => {
    await respond(batch([run('r102', 'prices/load', 'failure')]))
    // the second click lands before the run is read
    find('.rerun-failed').click()
    await openPanel('success')
    expect(urls()).toEqual([])
    expect(text(find('#rerun-panel-title'))).toBe('Rerun r100')
    expect(find('input.root').checked).toBe(false)
  })

  test('says how far creating the batch got and which dependents it left alone', async () => {
    await respond(batch(FINISHED, {planned: 5, creating: true}))
    expect(line('.creating')).toBe('Creating runs, 2 of 5 so far.')

    await go('/batches/b42')
    await respond(batch(FINISHED, {id: 'b42', planned: 5, interrupted: true, changed: [ROOT]}))
    expect(line('.interrupted'))
      .toBe('Apsis stopped while creating this batch. 2 of 5 planned runs exist.')
    expect(text(find('.left-alone .job-names > div'))).toBe('1 dependent was left alone since it changed.')
    expect(all('.left-alone .tooltiptext > div').map(text)).toEqual(['prices/fetch'])
  })

  test('moving to another batch drops the reply to a read in flight', async () => {
    const read = fetches.shift()
    await go('/batches/b42')
    read.resolve(batch(FINISHED))
    await flush()
    expect(find('.title')).toBe(null)
  })

  test('a failed read shows an error and an unknown batch is not found', async () => {
    await respond(failed(502))
    await advance(3000)
    fetches.shift().reject(new Error('offline'))
    await flush()
    expect(errors()).toEqual([`fetch ${batchUrl('b41')} 502 boom`, `fetch ${batchUrl('b41')} Error: offline`])

    await advance(3000)
    await respond(failed(404))
    expect(text(vm.$el)).toBe('No such rerun batch.')
  })
})
