import Vue from 'vue'
import router from '@/router'
import store from '@/store.js'

jest.mock('@/websocket.js', () => ({
  Socket: class { open() {} close() {} },
}))

const API = 'http://localhost/api/v1/runs/'
const DATE = {date: '2026-12-05'}

let fetches, vm

async function flush() {
  for (let i = 0; i < 20; i++)
    await null
}

const text = el => el.textContent.replace(/\s+/g, ' ').trim()
const find = selector => vm.$el.querySelector(selector)
const all = selector => Array.from(vm.$el.querySelectorAll(selector))
const panel = () => find('.rerun-panel')
const submit = () => find('.submit')
const footer = () => [text(find('.summary')), text(submit())]
const button = label => all('button').find(b => text(b) === label)
const rootBox = () => find('input.root')
const downstreamBox = () => find('.downstream input')
const box = label => find(`input[aria-label="Rerun ${label}"]`)

const ok = body => ({ok: true, status: 200, json: async () => body})
const failed = body => ({ok: false, status: 400, text: async () => body})

// the pending fetch of a url ending in `end`
function take(end) {
  const index = fetches.findIndex(f => f.url.endsWith(end))
  return index === -1 ? undefined : fetches.splice(index, 1)[0]
}

async function respond(end, response) {
  take(end).resolve(response)
  await flush()
}

async function click(el) {
  el.click()
  await flush()
}

// depth, box and text of each tree row, where `!` marks a box that can't be clicked
function rows() {
  return all('li').map(li => {
    const input = li.querySelector('input')
    const mark = input.indeterminate ? '~' : input.checked ? 'x' : ' '
    const instance = li.querySelector('.instance > div').cloneNode(true)
    instance.querySelectorAll('.tooltiptext').forEach(hover => hover.remove())
    return [
      parseInt(li.querySelector('.indent').style.width) / 24,
      '[' + mark + ']' + (input.disabled ? '!' : ''),
      ...Array.from(instance.children, text).filter(t => t),
    ].join(' ')
  })
}

const IN = {included: true, reason: null, parent: null}
const out = (reason, parent = null) => ({included: false, reason, parent})
const id = (job_id, args = DATE) => ({job_id, args})

function instance(job_id, state, parents, choice = IN, everything = choice, args = DATE) {
  const choices = {'not-succeeded': choice, everything}
  return {job_id, args, state, parents, choices, run_id: 'r9'}
}

const ROOT = id('prices/load')
const INSTANCES = [
  instance('options/inputs', 'error', [ROOT]),
  instance('symbols/check', 'error', [ROOT]),
  instance('symbols/sweep', 'failure', [ROOT], out('never')),
  instance('nightly/returns', 'success', [ROOT], out('succeeded'), IN),
  instance('deploy/model', 'running', [ROOT], out('in-flight')),
  instance('report/funding', 'error', [id('symbols/check'), id('options/inputs')]),
  instance('options/raw', 'error', [id('options/inputs')], IN, IN, {strategy: 'x'}),
  instance('options/raw', 'error', [id('options/inputs')], IN, IN, {strategy: 'y'}),
  instance('books/transfers', 'skipped', [id('symbols/sweep')],
    out('needs-parent', id('symbols/sweep'))),
]

function tree(fields) {
  return ok({
    root: {...ROOT, state: 'failure'},
    instances: INSTANCES,
    counts: {'not-succeeded': 5, everything: 6},
    ...fields,
  })
}

const EMPTY = {instances: [], counts: {'not-succeeded': 0, everything: 0}}
// the run's instance has succeeded, so rerun this run can be unticked
const SUCCEEDED = {root: {...ROOT, state: 'success'}}

async function open(response) {
  // a click in jsdom doesn't move focus
  find('button.rerun').focus()
  await click(find('button.rerun'))
  if (response)
    await respond('/downstream', response)
}

async function openDownstream(fields) {
  await open(tree(fields))
  await click(downstreamBox())
}

beforeEach(async () => {
  await router.push('/none').catch(() => {})
  await flush()
  document.head.innerHTML = '<link rel="icon" href="/static/favicon.svg">'
  store.state.errors.errors = []
  store.state.runs = new Map(['r1', 'r2'].map(run_id => [
    run_id, {run_id, job_id: 'prices/load', args: DATE, state: 'failure', times: {}},
  ]))
  fetches = []
  global.fetch = jest.fn((url, options) => new Promise((resolve, reject) => {
    fetches.push({url: url.toString(), options, resolve, reject})
  }))
  const el = document.createElement('div')
  document.body.appendChild(el)
  vm = new Vue({router, render: h => h('router-view')}).$mount(el)
  await router.push('/runs/r1')
  await flush()
})

afterEach(async () => {
  await router.push('/none').catch(() => {})
  await flush()
  vm.$destroy()
  document.body.innerHTML = ''
})

describe('rerun panel', () => {
  test('with nothing downstream it is a confirm that sends no body and shows the new run', async () => {
    await open()
    expect(text(find('h2#rerun-panel-title'))).toBe('Rerun r1')
    expect(text(find('.status'))).toBe('Reading dependents...')
    expect(footer()).toEqual(['this run', 'Rerun 1'])
    await respond('/downstream', tree({...EMPTY, ...SUCCEEDED}))
    expect(find('.downstream')).toBe(null)

    await click(rootBox())
    expect(footer()).toEqual(['nothing to rerun', 'Rerun 0'])
    expect(submit().disabled).toBe(true)
    await click(rootBox())

    // the second click lands before the button is disabled
    submit().click()
    await click(submit())
    expect(text(submit())).toBe('Starting...')
    const sent = fetches.filter(f => f.url.endsWith('/rerun'))
    expect(sent.map(f => [f.url, f.options])).toEqual([[API + 'r1/rerun', {method: 'POST'}]])
    await respond('/r1/rerun', ok({show_run_id: 'r2'}))
    expect(panel()).toBe(null)
    expect(router.currentRoute.path).toBe('/runs/r2')
  })

  test('rerun dependents shows two choices, their counts and the tree', async () => {
    await openDownstream()
    expect(all('fieldset label').map(text)).toEqual(['Failed', 'Everything'])
    expect(all('.choice > :last-child').map(text)).toEqual(['5 runs', '6 runs'])
    expect(rows()).toEqual([
      '0 [x] options/inputs(date=2026-12-05)',
      '1 [x] options/raw x2',
      '0 [x] symbols/check(date=2026-12-05)',
      '1 [x] report/funding(date=2026-12-05)',
      '0 [ ]! symbols/sweep(date=2026-12-05) never rerun in bulk',
      '1 [ ]! books/transfers(date=2026-12-05) needs symbols/sweep',
      '0 [ ]! nightly/returns(date=2026-12-05)',
      '0 [ ]! deploy/model(date=2026-12-05)',
    ])
    expect(find('li .state .name').textContent.trim()).toBe('error')
    expect(find('li .tree-row > .run-link').getAttribute('href')).toBe('/runs/r9')
    expect(find('.choice .info').getAttribute('aria-label')).toContain('failed, errored or were skipped')
    expect(footer()).toEqual(['this run + 5 dependents', 'Rerun 6'])
  })

  test('rows and groups can be unticked, which unticks what depends on them', async () => {
    await openDownstream()
    await click(box('options/inputs(date=2026-12-05)'))
    expect(rows()[3]).toBe('1 [ ]! report/funding(date=2026-12-05) needs options/inputs')
    expect(footer()).toEqual(['this run + 1 dependent', 'Rerun 2'])
    await click(box('symbols/check(date=2026-12-05)'))
    expect(rows()[3]).toBe('1 [ ]! report/funding(date=2026-12-05) needs 2 jobs that aren\'t being rerun')

    await click(box('options/inputs(date=2026-12-05)'))
    await click(find('button[aria-label="Expand options/raw"]'))
    await click(box('options/raw(strategy=x)'))
    expect(rows()[1]).toBe('1 [~] options/raw x2')
    await click(button('Collapse All'))
    expect(all('.to-rerun').map(text)).toEqual(['1 to rerun'])
  })

  test('says what the runs to rerun wait on outside the rerun', async () => {
    const root = {...ROOT, state: 'failure', waits_on: [id('books/close')]}
    const waiting = {...instance('options/inputs', 'error', [ROOT]), waits_on: [id('prices/feed')]}
    await openDownstream({root, instances: [waiting]})
    expect(text(find('.root-notes'))).toBe('waits on books/close outside this rerun')
    expect(rows()).toEqual(['0 [x] options/inputs(date=2026-12-05) waits on prices/feed outside this rerun'])
    expect(text(find('.waits button'))).toBe('2 runs wait on 2 jobs outside this rerun')
    await click(find('.waits button'))
    expect(all('.waits-jobs > div a').map(a => a.getAttribute('href')))
      .toEqual(['/job/books/close', '/job/prices/feed'])
  })

  test('sending includes the ticked rows and goes to the page of the batch', async () => {
    await openDownstream()
    await click(box('symbols/check(date=2026-12-05)'))
    // switching the choice sets the ticks back to what the server says
    await click(find('input[value="everything"]'))
    await click(box('2 instances of options/raw'))
    await click(submit())

    const sent = take('/r1/rerun')
    expect(sent.options.headers).toEqual({'Content-Type': 'application/json'})
    expect(JSON.parse(sent.options.body)).toEqual({
      downstream: 'everything',
      include: [id('options/inputs'), id('symbols/check'), id('nightly/returns'), id('report/funding')],
      rerun_root: true,
    })
    sent.resolve(ok({show_run_id: 'r2', rerun_batch: {id: 'b2'}}))
    await flush()
    expect(router.currentRoute.fullPath).toBe('/batches/b2')
  })

  test('a failed send shows why, with a link to a batch it names', async () => {
    await open(tree())
    const error = () => find('.footer .error-message')
    await click(submit())
    await respond('/r1/rerun', failed('{"error": "already being rerun in rerun batch b7"}'))
    expect(text(error())).toBe('already being rerun in rerun batch b7')
    expect(error().querySelector('a').getAttribute('href')).toBe('/batches/b7')

    await click(submit())
    await respond('/r1/rerun', failed('bad gateway'))
    expect(text(error())).toBe('bad gateway')
    await click(submit())
    take('/r1/rerun').reject(new Error('offline'))
    await flush()
    expect(text(error())).toBe('Error: offline')
  })

  test('a reply after the run page changed does not move the page and a refusal still shows', async () => {
    await open()
    await click(submit())
    const sent = take('/r1/rerun')
    await router.push('/runs/r2')
    await flush()
    sent.resolve(ok({show_run_id: 'r3'}))
    await flush()
    expect(router.currentRoute.path).toBe('/runs/r2')

    await open()
    await click(submit())
    const refused = take('/r2/rerun')
    await router.push('/runs/r1')
    await flush()
    refused.resolve(failed('{"error": "no runs to create"}'))
    await flush()
    expect(store.state.errors.errors.map(e => e.message)).toEqual(['rerun r2: no runs to create'])
  })

  test('escape closes the panel and focus goes back to rerun', async () => {
    await open()
    document.body.dispatchEvent(new KeyboardEvent('keydown', {key: 'Escape', bubbles: true}))
    await flush()
    expect(panel()).toBe(null)
    expect(document.activeElement).toBe(find('button.rerun'))
  })

  test('warns of a never job and of an unfinished run in a batch', async () => {
    await open(tree({root: {...ROOT, state: 'waiting', rerun: 'never', rerun_batch: 'b7'}}))
    expect(text(find('.warning'))).toContain('marked never to be rerun in bulk')
    expect(text(find('.in-batch'))).toContain('This job has an unfinished run in rerun batch b7.')
  })

  test('a tree that cannot be read leaves the plain rerun', async () => {
    await open()
    take('/downstream').reject(new Error('offline'))
    await flush()
    expect(text(find('.rerun-panel .error-message')))
      .toBe('Couldn\'t read the dependents, so only this run can be rerun.')
    expect(submit().disabled).toBe(false)
  })

  test('the other operations keep their confirm', async () => {
    all('.operation').find(el => text(el) === 'mark success')
      .dispatchEvent(new MouseEvent('mousedown'))
    await flush()
    await click(find('.modal button'))
    await respond('/r1/mark/success', ok({show_run_id: 'r2'}))
    expect(router.currentRoute.path).toBe('/runs/r2')
  })
})

describe('rerun panel changes to this run', () => {
  test('the env and command can be changed, previewed and sent with rerun this run', async () => {
    const envInput = () => find('.this-run input.env')
    const type = async (el, value) => {
      el.value = value
      el.dispatchEvent(new Event('input'))
      await flush()
    }
    await open(tree({...EMPTY, ...SUCCEEDED}))
    await respond('/rerun_changes', ok({
      env: {current: 'stable-1', pattern: 'stable-[0-9]+'},
      command: {current: 'load'},
    }))
    expect([envInput().value, find('.this-run textarea').value]).toEqual(['stable-1', 'load'])
    expect(find('.this-run .info').getAttribute('aria-label')).toContain('must match stable-[0-9]+.')

    await type(envInput(), 'stable-2')
    expect(Array.from(find('.changes').querySelectorAll('.value'), el => el.textContent))
      .toEqual(['stable-1', 'stable-2'])
    await click(rootBox())
    expect(find('.this-run').disabled).toBe(true)
    expect(find('.changes')).toBe(null)
    await click(rootBox())

    await click(submit())
    expect(JSON.parse(take('/r1/rerun').options.body)).toEqual({changes: {env: 'stable-2'}})
  })
})
