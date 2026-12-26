import Vue from 'vue'
import RerunPanel from '@/components/RerunPanel'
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
// text of each child of an element, spaced as the layout shows them
const parts = el => Array.from(el.children, text).filter(t => t).join(' ')
const panel = () => find('.rerun-panel')
const submit = () => find('.submit')
const footer = () => [text(find('.summary')), text(submit())]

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

const button = label => all('button').find(b => text(b) === label)
const rootBox = () => find('input.root')
const downstreamBox = () => find('.downstream input')
const radio = value => find(`input[type="radio"][value="${value}"]`)
const box = label => find(`input[aria-label="${label}"]`)

async function press(key) {
  document.body.dispatchEvent(new KeyboardEvent('keydown', {key, bubbles: true}))
  await flush()
}

// a copy of an element without its hidden hovers
function shown(el) {
  const copy = el.cloneNode(true)
  copy.querySelectorAll('.tooltiptext').forEach(hover => hover.remove())
  return copy
}

// the text, label and hover lines of each note with a hover
const notes = () => all('.job-names').map(el => [
  text(shown(el)),
  el.getAttribute('aria-label'),
  Array.from(el.querySelectorAll('.tooltiptext > div'), text),
])

// depth, box and text of each tree row, where `!` marks a box that can't be clicked
function rows() {
  return all('li').map(li => {
    const input = li.querySelector('input')
    const mark = input.indeterminate ? '~' : input.checked ? 'x' : ' '
    return [
      parseInt(li.querySelector('.indent').style.width) / 24,
      '[' + mark + ']' + (input.disabled ? '!' : ''),
      parts(shown(li.querySelector('.instance > div'))),
    ].join(' ')
  })
}

const IN = {included: true, reason: null, parent: null}
const out = (reason, parent = null) => ({included: false, reason, parent})
const id = (job_id, args = DATE) => ({job_id, args})

function instance(job_id, state, parents, choice = IN, everything = choice, args = DATE) {
  const choices = {'not-succeeded': choice, everything}
  return {job_id, args, state, parents, choices, rerun: 'not-succeeded', run_id: 'r9'}
}

const ROOT = id('prices/load')
const INSTANCES = [
  instance('options/inputs', 'error', [ROOT]),
  instance('symbols/check', 'error', [ROOT]),
  instance('symbols/sweep', 'failure', [ROOT], out('never')),
  instance('nightly/returns', 'success', [ROOT], out('succeeded'), IN),
  instance('deploy/model', 'running', [ROOT], out('in-flight')),
  instance('loop/feed', 'error', [ROOT], out('cycle')),
  instance('report/funding', 'error', [id('symbols/check'), id('options/inputs')]),
  instance('options/raw', 'error', [id('options/inputs')], IN, IN, {strategy: 'x'}),
  instance('options/raw', 'error', [id('options/inputs')], IN, IN, {strategy: 'y'}),
  instance('books/transfers', 'skipped', [id('symbols/sweep')],
    out('needs-parent', id('symbols/sweep'))),
]

function tree(fields) {
  return ok({
    root: {...ROOT, state: 'failure', rerun: 'not-succeeded'},
    instances: INSTANCES,
    counts: {'not-succeeded': 5, everything: 6},
    ...fields,
  })
}

const EMPTY = {instances: [], counts: {'not-succeeded': 0, everything: 0}}
// the run's instance has succeeded, so rerun this run can be unticked
const SUCCEEDED = {root: {...ROOT, state: 'success', rerun: 'not-succeeded'}}

const batch = () => ok({show_run_id: 'r2', rerun_batch: {id: 'b2', planned: 6, creating: true}})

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
  test('with nothing downstream it is a short confirm, also while the tree is read', async () => {
    expect(panel()).toBe(null)
    await open()
    expect(document.activeElement).toBe(panel())
    expect(panel().getAttribute('role')).toBe('dialog')
    expect(text(find('h2#rerun-panel-title'))).toBe('Rerun r1')
    expect(parts(find('.rerun-panel .run'))).toBe('prices/load(date=2026-12-05) failure')
    expect(rootBox().checked).toBe(true)
    expect(text(find('.status'))).toBe('Reading dependents...')
    expect(footer()).toEqual(['this run', 'Rerun 1'])
    expect(submit().disabled).toBe(false)

    expect(fetches.map(f => f.url)).toContain(API + 'r1/downstream')
    await respond('/downstream', tree({...EMPTY, ...SUCCEEDED}))
    expect(find('.status')).toBe(null)
    expect(find('.downstream')).toBe(null)
    expect(find('.warning')).toBe(null)
    expect(footer()).toEqual(['this run', 'Rerun 1'])

    await click(rootBox())
    expect(footer()).toEqual(['nothing to rerun', 'Rerun 0'])
    expect(submit().disabled).toBe(true)
  })

  test('a plain rerun sends no body and shows the new run', async () => {
    await open(tree())
    // ticked but not sent, since rerun dependents is unticked again
    await click(downstreamBox())
    await click(downstreamBox())
    await click(submit())
    expect(submit().disabled).toBe(true)
    const sent = take('/r1/rerun')
    expect(sent.url).toBe(API + 'r1/rerun')
    expect(sent.options).toEqual({method: 'POST'})

    sent.resolve(ok({show_run_id: 'r2'}))
    await flush()
    expect(panel()).toBe(null)
    expect(router.currentRoute.path).toBe('/runs/r2')
    expect(find('.notice')).toBe(null)
  })

  test('rerun dependents shows two choices, their counts and the tree', async () => {
    await open(tree())
    expect(downstreamBox().checked).toBe(false)
    expect(text(find('.downstream'))).toBe('Rerun dependents')
    expect(find('fieldset')).toBe(null)
    expect(all('li')).toEqual([])

    await click(downstreamBox())
    expect(all('fieldset label').map(text)).toEqual(['Failed', 'Everything'])
    expect(all('.choice > :last-child').map(text)).toEqual(['5 runs', '6 runs'])
    expect(radio('not-succeeded').checked).toBe(true)
    expect(rows()).toEqual([
      '0 [x] options/inputs(date=2026-12-05)',
      '1 [x] options/raw x2',
      '0 [x] symbols/check(date=2026-12-05)',
      '1 [x] report/funding(date=2026-12-05)',
      '0 [ ]! symbols/sweep(date=2026-12-05) never rerun in bulk',
      '1 [ ]! books/transfers(date=2026-12-05) needs symbols/sweep',
      '0 [ ]! nightly/returns(date=2026-12-05)',
      '0 [ ]! deploy/model(date=2026-12-05)',
      '0 [ ]! loop/feed(date=2026-12-05) in a dependency cycle',
    ])
    expect(all('li .state .name').map(text)).toEqual(
      ['error', 'error', 'error', 'error', 'failure', 'skipped', 'success', 'running', 'error'])
    expect(footer()).toEqual(['this run + 5 dependents', 'Rerun 6'])
  })

  test('each choice has an explanation that takes focus and sits outside its label', async () => {
    await openDownstream()
    const marks = all('.choice [tabindex="0"]')
    const explanations = [
      'Reruns the dependents that failed, errored or were skipped.',
      'Reruns every dependent, including ones that succeeded. Jobs set to rerun: never are left out.',
    ]
    expect(marks.map(el => [
      el.getAttribute('role'), el.getAttribute('aria-label'), text(el.querySelector('.tooltiptext')),
    ])).toEqual(explanations.map(explanation => ['img', explanation, explanation]))

    // in a browser a click inside a label picks its radio, which jsdom doesn't do
    expect(all('label [tabindex]')).toEqual([])
  })

  test('everything says how many ticked runs succeeded of jobs not marked rerun: always', async () => {
    const succeeded = (job_id, rerun) =>
      ({...instance(job_id, 'success', [ROOT], out('succeeded'), IN), rerun})
    await openDownstream({instances: [
      instance('options/inputs', 'error', [ROOT]),
      succeeded('nightly/returns', 'not-succeeded'),
      succeeded('nightly/volume', 'not-succeeded'),
      succeeded('nightly/marks', 'always'),
    ]})
    const line = () => find('.succeeded') && text(find('.succeeded'))
    expect(line()).toBe(null)

    await click(radio('everything'))
    expect(line()).toBe('2 succeeded runs are of jobs not marked rerun: always.')
    await click(box('Rerun nightly/returns(date=2026-12-05)'))
    expect(line()).toBe('1 succeeded run is of a job not marked rerun: always.')
    await click(box('Rerun nightly/volume(date=2026-12-05)'))
    expect(line()).toBe(null)
  })

  test('each row of one instance links to its deciding run and a group row does not', async () => {
    const raw = (strategy, run_id) =>
      ({...instance('options/raw', 'error', [ROOT], IN, IN, {strategy}), run_id})
    await openDownstream({instances: [
      // the deciding run need not be the newest
      {...instance('options/inputs', 'error', [ROOT]), run_ids: ['r11', 'r19'], run_id: 'r11'},
      raw('x', 'r12'),
      raw('y', 'r13'),
    ]})
    const links = () => all('li').map(li => Array.from(
      li.querySelectorAll('.tree-row > .run-link'), a => [text(a), a.getAttribute('href')]))
    expect(links()).toEqual([[['r11', '/runs/r11']], []])

    await click(find('button[aria-label="Expand options/raw"]'))
    expect(links().slice(2)).toEqual([[['r12', '/runs/r12']], [['r13', '/runs/r13']]])
  })

  for (const [how, answer] of [
    ['is being read', null],
    ['can not be read', failed('boom')],
    ['says the run has no success', tree()],
  ])
    test(`rerun this run is ticked and locked while the tree ${how}`, async () => {
      await open(answer)
      expect([rootBox().checked, rootBox().disabled]).toEqual([true, true])
    })

  test('unticking a row unticks what depends on it through any parent, until ticked again', async () => {
    await openDownstream()
    await click(box('Rerun options/inputs(date=2026-12-05)'))
    const needs = 'needs options/inputs'
    expect(rows().slice(0, 4)).toEqual([
      '0 [ ] options/inputs(date=2026-12-05)',
      '1 [ ]! options/raw x2 ' + needs,
      '0 [x] symbols/check(date=2026-12-05)',
      '1 [ ]! report/funding(date=2026-12-05) ' + needs,
    ])
    expect(footer()).toEqual(['this run + 1 dependent', 'Rerun 2'])

    await click(box('Rerun symbols/check(date=2026-12-05)'))
    const several = 'needs 2 jobs that aren\'t being rerun'
    expect(rows()[3]).toBe('1 [ ]! report/funding(date=2026-12-05) ' + several)
    const names = ['symbols/check', 'options/inputs']
    expect(notes()).toEqual([[several, several + ', symbols/check, options/inputs', names]])

    await click(box('Rerun symbols/check(date=2026-12-05)'))
    await click(box('Rerun options/inputs(date=2026-12-05)'))
    expect(rows()[3]).toBe('1 [x] report/funding(date=2026-12-05)')
    expect(footer()).toEqual(['this run + 5 dependents', 'Rerun 6'])

    // a parent the choice leaves out is not named or counted
    await click(button('Cancel'))
    await openDownstream({instances: [
      instance('books/load', 'error', [ROOT]),
      instance('books/check', 'success', [id('books/load')], out('succeeded'), IN),
      instance('books/report', 'error', [id('books/check')]),
      instance('books/close', 'error', [id('books/load'), id('books/check')]),
    ]})
    await click(box('Rerun books/load(date=2026-12-05)'))
    expect(rows()).toEqual([
      '0 [ ] books/load(date=2026-12-05)',
      '1 [ ]! books/check(date=2026-12-05)',
      '2 [ ]! books/report(date=2026-12-05) needs books/load',
      '1 [ ]! books/close(date=2026-12-05) needs books/load',
    ])
  })

  test('a group opens into its instances and ticks, unticks and partly ticks them', async () => {
    await openDownstream()
    const group = () => box('Rerun 2 instances of options/raw')
    expect(rows().length).toBe(9)
    await click(find('button[aria-label="Expand options/raw"]'))
    expect(rows().slice(1, 4)).toEqual([
      '1 [x] options/raw x2',
      '2 [x] options/raw(strategy=x)',
      '2 [x] options/raw(strategy=y)',
    ])

    await click(box('Rerun options/raw(strategy=x)'))
    expect(rows()[1]).toBe('1 [~] options/raw x2')
    expect(footer()).toEqual(['this run + 4 dependents', 'Rerun 5'])
    await click(group())
    expect(rows().slice(1, 4)).toEqual([
      '1 [x] options/raw x2',
      '2 [x] options/raw(strategy=x)',
      '2 [x] options/raw(strategy=y)',
    ])
    await click(group())
    expect(rows().slice(1, 4)).toEqual([
      '1 [ ] options/raw x2',
      '2 [ ] options/raw(strategy=x)',
      '2 [ ] options/raw(strategy=y)',
    ])
    expect(footer()).toEqual(['this run + 3 dependents', 'Rerun 4'])
  })

  test('a row or the run says what it waits on outside the rerun, ticked or not', async () => {
    const feeds = Array.from({length: 10}, (_, i) => 'prices/feed_' + i)
    const root = {
      ...ROOT,
      state: 'failure',
      rerun: 'not-succeeded',
      waits_on: feeds.map(job_id => id(job_id)),
    }
    const closes = [id('books/close', {region: 'us'}), id('books/close', {region: 'eu'})]
    const sweep = instance('symbols/sweep', 'failure', [ROOT], out('never'))
    await openDownstream({
      root,
      instances: [
        {...instance('options/inputs', 'error', [ROOT]), waits_on: closes},
        {...sweep, waits_on: [id('books/close')]},
      ],
    })

    const waits = 'waits on books/close outside this rerun'
    expect(rows()).toEqual([
      '0 [x] options/inputs(date=2026-12-05) ' + waits,
      '0 [ ]! symbols/sweep(date=2026-12-05) never rerun in bulk ' + waits,
    ])
    const several = 'waits on 10 jobs outside this rerun'
    expect(text(shown(find('.root-notes')))).toBe(several)
    const lines = [...feeds.slice(0, 8), 'and 2 more']
    expect(notes()).toEqual([[several, several + ', ' + lines.join(', '), lines]])
    const note = find('.job-names')
    expect([note.getAttribute('tabindex'), note.getAttribute('role')]).toEqual(['0', 'img'])
  })

  test('one line sums up what the runs to rerun wait on outside the rerun', async () => {
    const waits = (...job_ids) => job_ids.map(job_id => id(job_id))
    const root = {...SUCCEEDED.root, waits_on: waits('books/close')}
    const closes = [id('books/close', {region: 'us'}), id('books/close', {region: 'eu'})]
    const waiting = (job_id, parent, waits_on) =>
      ({...instance(job_id, 'error', [parent]), waits_on})
    const sweep = instance('symbols/sweep', 'failure', [ROOT], out('never'))
    const instances = [
      waiting('options/inputs', ROOT, [...closes, id('symbols/list')]),
      waiting('symbols/check', ROOT, waits('books/close')),
      waiting('report/funding', id('options/inputs'), waits('prices/feed')),
      {...sweep, waits_on: waits('books/holidays')},
    ]
    await openDownstream({root, instances})

    const line = () => find('.waits button')
    const jobs = () => all('.waits-jobs > div')
      .map(el => [el.querySelector('a').getAttribute('href'), parts(el)])
    expect(text(line())).toBe('4 runs wait on 3 jobs outside this rerun')
    expect(line().getAttribute('aria-expanded')).toBe('false')
    expect(jobs()).toEqual([])
    await click(line())
    expect(line().getAttribute('aria-expanded')).toBe('true')
    expect(jobs()).toEqual([
      ['/job/books/close', 'books/close 3 runs'],
      ['/job/prices/feed', 'prices/feed 1 run'],
      ['/job/symbols/list', 'symbols/list 1 run'],
    ])

    // unticking a row also unticks what depends on it
    await click(box('Rerun options/inputs(date=2026-12-05)'))
    expect(text(line())).toBe('2 runs wait on 1 job outside this rerun')
    expect(jobs()).toEqual([['/job/books/close', 'books/close 2 runs']])
    await click(box('Rerun symbols/check(date=2026-12-05)'))
    expect(text(line())).toBe('This run waits on 1 job outside this rerun')
    await click(box('Rerun symbols/check(date=2026-12-05)'))
    await click(rootBox())
    expect(text(line())).toBe('1 run waits on 1 job outside this rerun')
    await click(box('Rerun symbols/check(date=2026-12-05)'))
    expect(find('.waits')).toBe(null)

    // a reply from an older server has no waits_on
    await click(button('Cancel'))
    await openDownstream()
    expect(find('.waits')).toBe(null)
  })

  test('a group that can not be ticked shows the reason its instances share', async () => {
    const never = strategy => instance(
      'options/raw', 'error', [ROOT], out('never'), out('never'), {strategy})
    const left = (strategy, reason) => instance(
      'symbols/check', 'error', [ROOT], out(reason), out(reason), {strategy})
    // a group of mixed states has no state label
    const busy = (strategy, state) => instance(
      'deploy/model', state, [ROOT], out('in-flight'), out('in-flight'), {strategy})
    await openDownstream({instances: [
      never('x'), never('y'), left('x', 'never'), left('y', 'cycle'),
      busy('x', 'running'), busy('y', 'waiting'),
    ]})
    expect(rows()).toEqual([
      '0 [ ]! options/raw x2 never rerun in bulk',
      '0 [ ]! symbols/check x2',
      '0 [ ]! deploy/model x2 in flight',
    ])
  })

  test('a closed row says how many rows under it will be rerun', async () => {
    const counts = () => all('li').filter(li => li.querySelector('.to-rerun'))
      .map(li => [text(li.querySelector('.instance a')), text(li.querySelector('.to-rerun'))])
    await openDownstream()
    // only the group starts closed, and it counts its own instances
    expect(counts()).toEqual([['options/raw', '2 to rerun']])

    await click(button('Collapse All'))
    expect(counts()).toEqual([['options/inputs', '2 to rerun'], ['symbols/check', '1 to rerun']])
    await click(box('Rerun symbols/check(date=2026-12-05)'))
    expect(counts()).toEqual([['options/inputs', '2 to rerun']])
  })

  test('switching the choice sets the ticks back to what the server says', async () => {
    await openDownstream()
    await click(box('Rerun options/inputs(date=2026-12-05)'))
    await click(radio('everything'))
    expect(rows()[0]).toBe('0 [x] options/inputs(date=2026-12-05)')
    expect(rows()[6]).toBe('0 [x] nightly/returns(date=2026-12-05)')
    expect(footer()).toEqual(['this run + 6 dependents', 'Rerun 7'])
  })

  test('sending includes the ticked rows and goes to the page of the batch', async () => {
    await openDownstream()
    await click(box('Rerun symbols/check(date=2026-12-05)'))
    await click(box('Rerun 2 instances of options/raw'))
    await click(radio('everything'))
    await click(box('Rerun symbols/check(date=2026-12-05)'))
    await click(box('Rerun 2 instances of options/raw'))
    await click(submit())

    const sent = take('/r1/rerun')
    expect(sent.options.method).toBe('POST')
    expect(sent.options.headers).toEqual({'Content-Type': 'application/json'})
    expect(JSON.parse(sent.options.body)).toEqual({
      downstream: 'everything',
      include: [id('options/inputs'), id('nightly/returns')],
      rerun_root: true,
    })
    // what the rerun covers can't change under a refusal that is still on its way
    expect([downstreamBox(), ...all('input[type=radio]')].map(i => i.disabled)).toEqual([true, true, true])

    sent.resolve(batch())
    await flush()
    expect(panel()).toBe(null)
    expect(router.currentRoute.fullPath).toBe('/batches/b2')
  })

  test('unticking rerun this run sends only what is downstream', async () => {
    await openDownstream(SUCCEEDED)
    await click(rootBox())
    expect(footer()).toEqual(['5 dependents', 'Rerun 5'])
    await click(submit())
    const sent = take('/r1/rerun')
    expect(JSON.parse(sent.options.body)).toEqual({
      downstream: 'not-succeeded',
      include: [
        id('options/inputs'),
        id('symbols/check'),
        id('report/funding'),
        id('options/raw', {strategy: 'x'}),
        id('options/raw', {strategy: 'y'}),
      ],
      rerun_root: false,
    })
  })

  test('the panel says the job has an unfinished run in a batch, with or without dependents', async () => {
    const line = () => find('.in-batch') && text(find('.in-batch'))
    await openDownstream({root: {...ROOT, state: 'waiting', rerun_batch: null}})
    expect(line()).toBe(null)
    await click(button('Cancel'))

    await open(tree({root: {...ROOT, state: 'waiting', rerun_batch: 'b7'}}))
    const warning = 'This job has an unfinished run in rerun batch b7. ' +
      'Rerunning this run alone won\'t wait for that batch\'s upstream.'
    expect(line()).toBe(warning)
    expect(find('.in-batch a').getAttribute('href')).toBe('/batches/b7')
    await click(downstreamBox())
    expect(line()).toBe(warning)
  })

  test('a failed tree read still allows a plain rerun', async () => {
    await open(failed('boom'))
    const message = 'Couldn\'t read the dependents, so only this run can be rerun.'
    expect(text(find('.rerun-panel .error-message'))).toBe(message)
    expect(find('.downstream')).toBe(null)
    await click(submit())
    const sent = take('/r1/rerun')
    expect(sent.options).toEqual({method: 'POST'})
    // the panel can be closed once the reply is in
    sent.resolve(failed('nope'))
    await flush()

    await click(button('Cancel'))
    await open()
    take('/downstream').reject(new Error('offline'))
    await flush()
    expect(text(find('.rerun-panel .error-message'))).toBe(message)
  })

  test('rerun dependents with none ticked is still sent for the server to judge', async () => {
    await openDownstream({instances: [instance('deploy/model', 'running', [ROOT], out('in-flight'))]})
    expect(footer()).toEqual(['this run', 'Rerun 1'])
    await click(submit())
    const sent = take('/r1/rerun')
    expect(JSON.parse(sent.options.body))
      .toEqual({downstream: 'not-succeeded', include: [], rerun_root: true})
  })

  test('a failed rerun shows the error and keeps the ticks', async () => {
    await openDownstream()
    await click(box('Rerun symbols/check(date=2026-12-05)'))
    const before = rows()
    await click(submit())
    await respond('/r1/rerun', failed('{"error": "no runs to create"}'))
    expect(text(find('.footer .error-message'))).toBe('no runs to create')
    expect(rows()).toEqual(before)
    expect(submit().disabled).toBe(false)

    await click(submit())
    expect(find('.footer .error-message')).toBe(null)
    await respond('/r1/rerun', failed('bad gateway'))
    expect(text(find('.footer .error-message'))).toBe('bad gateway')

    await click(submit())
    await respond('/r1/rerun', failed(''))
    expect(text(find('.footer .error-message'))).toBe('the server replied with status 400')

    await click(submit())
    take('/r1/rerun').reject(new Error('offline'))
    await flush()
    expect(text(find('.footer .error-message'))).toBe('Error: offline')
    expect(router.currentRoute.path).toBe('/runs/r1')
  })

  test('a refusal is cleared once the choice changes or rerun dependents is unticked', async () => {
    await openDownstream()
    for (const change of [() => radio('everything'), downstreamBox]) {
      await click(submit())
      await respond('/r1/rerun', failed('{"error": "no runs to create"}'))
      await click(change())
      expect(find('.footer .error-message')).toBe(null)
    }
  })

  test('a refusal that names a rerun batch links to its page', async () => {
    await openDownstream()
    await click(submit())
    const message = 'prices/load(date=2026-12-05) is already being rerun in rerun batch b7'
    await respond('/r1/rerun', failed(JSON.stringify({error: message})))
    expect(text(find('.footer .error-message'))).toBe(message)
    const link = find('.footer .error-message a')
    expect([text(link), link.getAttribute('href')]).toEqual(['b7', '/batches/b7'])
  })

  test('escape and both buttons close the panel and focus goes back to rerun', async () => {
    await open()
    const read = take('/downstream')
    await press('Enter')
    expect(panel()).not.toBe(null)
    await press('Escape')
    expect(panel()).toBe(null)
    expect(document.activeElement).toBe(find('button.rerun'))
    expect(read.options.signal.aborted).toBe(true)
    // the key listener went with the panel
    document.activeElement.blur()
    await press('Escape')
    expect(document.activeElement).toBe(document.body)

    await open()
    await click(find('button[aria-label="Close"]'))
    expect(panel()).toBe(null)
    await open()
    await click(button('Cancel'))
    expect(panel()).toBe(null)
    expect(document.activeElement).toBe(find('button.rerun'))

    // leaving the page releases the read too
    await open()
    const left = take('/downstream')
    await router.push('/none').catch(() => {})
    await flush()
    expect(left.options.signal.aborted).toBe(true)
  })

  test('the panel cannot be closed or sent again while a rerun is being sent', async () => {
    await open()
    // the second click lands before the button is disabled
    submit().click()
    submit().click()
    await flush()
    expect(fetches.filter(f => f.url.endsWith('/r1/rerun')).length).toBe(1)
    expect([button('Cancel').disabled, find('.close').disabled]).toEqual([true, true])
    expect(text(submit())).toBe('Starting...')
    await press('Escape')
    expect(panel()).not.toBe(null)

    await respond('/r1/rerun', ok({show_run_id: 'r2'}))
    expect(router.currentRoute.path).toBe('/runs/r2')
    expect(panel()).toBe(null)
  })

  test('a reply that arrives after the run page changed does not move the page', async () => {
    await open()
    await click(submit())
    await router.push('/runs/r2')
    await flush()
    await respond('/r1/rerun', ok({show_run_id: 'r3'}))
    expect(router.currentRoute.path).toBe('/runs/r2')
  })

  test('a refusal that arrives after the run page changed shows as a page error', async () => {
    await open()
    await click(submit())
    const sent = take('/r1/rerun')
    await router.push('/runs/r2')
    await flush()
    sent.resolve(failed('{"error": "no runs to create"}'))
    await flush()
    expect(store.state.errors.errors.map(e => e.message)).toEqual(['rerun r1: no runs to create'])
  })

  test('a panel opened to rerun failed sends nothing while the tree is read', async () => {
    vm.$destroy()
    const props = {run: store.state.runs.get('r1'), rerunFailed: true}
    vm = new Vue({router, render: h => h(RerunPanel, {props})}).$mount()
    await flush()
    expect(submit().disabled).toBe(true)

    // a tree that can't be read leaves the plain rerun
    await respond('/downstream', failed('boom'))
    expect(submit().disabled).toBe(false)
  })

  test('escape in the filter box clears it and keeps the panel open', async () => {
    await openDownstream()
    await click(box('Rerun symbols/check(date=2026-12-05)'))
    const filter = find('.tree .controls input')
    filter.value = 'symbols'
    filter.dispatchEvent(new Event('input'))
    filter.dispatchEvent(new Event('change'))
    await flush()
    for (const type of ['keydown', 'keyup'])
      filter.dispatchEvent(new KeyboardEvent(type, {key: 'Escape', keyCode: 27, bubbles: true}))
    await flush()
    expect(filter.value).toBe('')
    expect(box('Rerun symbols/check(date=2026-12-05)').checked).toBe(false)

    box('Rerun options/inputs(date=2026-12-05)')
      .dispatchEvent(new KeyboardEvent('keydown', {key: 'Escape', bubbles: true}))
    await flush()
    expect(panel()).toBe(null)
  })

  test('a never job warns', async () => {
    await openDownstream({root: {...ROOT, rerun: 'never'}})
    expect(text(find('.warning'))).toBe(
      'This job is marked never to be rerun in bulk. Rerunning this one run is still allowed.')
    expect(submit().disabled).toBe(false)
  })

  test('the other operations keep their confirm', async () => {
    all('.operation').find(el => text(el) === 'mark success')
      .dispatchEvent(new MouseEvent('mousedown'))
    await flush()
    expect(panel()).toBe(null)
    expect(text(find('.modal .message'))).toBe('Mark Success r1?')
    await click(find('.modal button'))
    await respond('/r1/mark/success', ok({show_run_id: 'r2'}))
    expect(router.currentRoute.path).toBe('/runs/r2')
    expect(panel()).toBe(null)
  })
})

const ENV = {current: 'stable-1', pattern: 'stable-[0-9]+'}
const COMMAND = {current: 'load --date 2026-12-05'}
const ENV_INFO = 'Runs this run from another env. Its dependents keep their own. ' +
  'The name must match stable-[0-9]+.'
const COMMAND_INFO =
  'Runs this command for this one rerun. Its dependents and later runs keep the job\'s command.'

async function type(el, value) {
  el.value = value
  el.dispatchEvent(new Event('input'))
  await flush()
}

async function openChanges(offered, response = tree(EMPTY)) {
  await open(response)
  await respond('/rerun_changes', ok(offered))
}

const envInput = () => find('.this-run input.env')
const commandBox = () => find('.this-run textarea.command')
// text of each changed field above the footer, keeping the whitespace of values
const changed = () => all('.changes > div').map(div => [
  text(div.firstChild), ...Array.from(div.querySelectorAll('.value'), el => el.textContent),
])

async function send() {
  await click(submit())
  return take('/r1/rerun')
}

describe('rerun panel changes to this run', () => {
  for (const [how, answer] of [
    ['offers nothing', read => read.resolve(ok({}))],
    ['refuses the read', read => read.resolve(failed('boom'))],
    ['cannot be reached', read => read.reject(new Error('offline'))],
  ])
    test(`there is no block when the server ${how}`, async () => {
      await open(tree(EMPTY))
      const read = take('/rerun_changes')
      expect(read.url).toBe(API + 'r1/rerun_changes')
      answer(read)
      await flush()
      expect(find('.this-run')).toBe(null)
      expect(find('.rerun-panel .error-message')).toBe(null)
      expect((await send()).options).toEqual({method: 'POST'})
      // the panel still renders
      expect(submit().disabled).toBe(true)
    })

  for (const [fields, offered, values, infos] of [
    ['env', {env: ENV}, ['stable-1', null], [ENV_INFO]],
    ['command', {command: COMMAND}, [null, COMMAND.current], [COMMAND_INFO]],
    ['env and command', {env: ENV, command: COMMAND}, ['stable-1', COMMAND.current],
      [ENV_INFO, COMMAND_INFO]],
  ])
    test(`the block has a field for ${fields} holding the current value`, async () => {
      await openChanges(offered)
      expect([envInput(), commandBox()].map(el => el && el.value)).toEqual(values)
      expect(all('.this-run [tabindex="0"]').map(el =>
        [el.getAttribute('aria-label'), text(el.querySelector('.tooltiptext'))]
      )).toEqual(infos.map(info => [info, info]))
      expect(find('.changes')).toBe(null)
    })

  test('a field left alone or put back is not sent', async () => {
    await openChanges({env: ENV, command: COMMAND}, tree())
    await type(envInput(), 'stable-2')
    await type(envInput(), 'stable-1')
    expect(find('.changes')).toBe(null)
    const plain = await send()
    expect(plain.options).toEqual({method: 'POST'})
    plain.resolve(failed('no'))
    await flush()

    await click(downstreamBox())
    expect(Object.keys(JSON.parse((await send()).options.body)))
      .toEqual(['downstream', 'include', 'rerun_root'])
  })

  test('newlines at the end of the command are not a change', async () => {
    await openChanges({command: {current: COMMAND.current + '\n'}})
    await type(commandBox(), COMMAND.current + '\n\n')
    expect(find('.changes')).toBe(null)
    expect((await send()).options).toEqual({method: 'POST'})
  })

  test('changes are sent alone on a plain rerun, which shows the new run', async () => {
    await openChanges({env: ENV, command: COMMAND})
    const command = 'load  --date "2026-12-06" \n --force  '
    await type(commandBox(), command)
    const sent = await send()
    expect(sent.options.headers).toEqual({'Content-Type': 'application/json'})
    expect(JSON.parse(sent.options.body)).toEqual({changes: {command}})

    sent.resolve(ok({show_run_id: 'r2'}))
    await flush()
    expect(router.currentRoute.path).toBe('/runs/r2')
  })

  test('changes are sent along with downstream runs', async () => {
    await openChanges({env: ENV}, tree())
    await click(downstreamBox())
    await type(envInput(), 'stable-2')
    const body = JSON.parse((await send()).options.body)
    expect(body.changes).toEqual({env: 'stable-2'})
    expect(body.downstream).toBe('not-succeeded')
    expect(body.rerun_root).toBe(true)
  })

  test('the panel says what will change, keeping the text as typed', async () => {
    await openChanges({env: ENV, command: COMMAND})
    await type(commandBox(), 'echo  <b>one</b>\ntwo  ')
    expect(changed()).toEqual(
      [['command will change from', COMMAND.current, 'echo  <b>one</b>\ntwo  ']])
    expect(find('.changes b')).toBe(null)

    await type(envInput(), 'stable-2')
    expect(changed().map(field => field[0]))
      .toEqual(['env will change from', 'command will change from'])
    expect(changed()[0].slice(1)).toEqual(['stable-1', 'stable-2'])
  })

  test('the block is off and nothing from it is sent without rerun this run', async () => {
    await openChanges({env: ENV}, tree(SUCCEEDED))
    await click(downstreamBox())
    await type(envInput(), 'stable-2')
    await click(rootBox())
    expect(find('.this-run').disabled).toBe(true)
    expect(find('.changes')).toBe(null)
    const sent = await send()
    expect(JSON.parse(sent.options.body)).not.toHaveProperty('changes')
    sent.resolve(failed('no'))
    await flush()

    await click(rootBox())
    expect(find('.this-run').disabled).toBe(false)
    expect(envInput().value).toBe('stable-2')
    expect(changed()).toEqual([['env will change from', 'stable-1', 'stable-2']])
  })

  test('escape in a field of this run keeps the panel open', async () => {
    await openChanges({env: ENV, command: COMMAND})
    for (const field of [envInput(), commandBox()]) {
      field.dispatchEvent(new KeyboardEvent('keydown', {key: 'Escape', bubbles: true}))
      await flush()
      expect(panel()).not.toBe(null)
    }
  })
})
