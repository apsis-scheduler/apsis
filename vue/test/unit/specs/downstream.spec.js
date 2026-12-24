import {
  clickCheckbox, getBlocked, getCheckbox, getDependentKeys, getTicked,
  getTickedBelow, getTreeRows, instanceKey, instanceName,
} from '@/downstream'

const IN = {included: true, reason: null, parent: null}
const out = (reason, parent = null) => ({included: false, reason, parent})
const id = (job_id, args = {}) => ({job_id, args})

function instance(job_id, parents, choice = IN, args = {}, state = 'error') {
  return {job_id, args, state, parents, choices: {'not-succeeded': choice, everything: IN}}
}

const ROOT = id('prices/load')
const a = instance('options/inputs', [ROOT])
const b = instance('symbols/check', [ROOT])
// drawn under b and also depends on a
const c = instance('report/funding', [id('symbols/check'), id('options/inputs')])
const d = instance('report/totals', [id('report/funding')])
const e = instance('nightly/returns', [ROOT], out('succeeded'), {}, 'success')
const f = instance('options/raw', [id('options/inputs')], IN, {strategy: 'x'})
const g = instance('options/raw', [id('options/inputs'), id('options/raw', {strategy: 'x'})], IN, {strategy: 'y'})
const INSTANCES = [a, b, c, d, e, f, g]
const [A, B, C, D, E, F, G] = INSTANCES.map(instanceKey)
const DEPENDENTS = getDependentKeys(INSTANCES)

const ticked = unticked =>
  getTicked(INSTANCES, 'not-succeeded', unticked, getBlocked(DEPENDENTS, unticked))
const checkbox = (members, unticked) => getCheckbox(
  members, 'not-succeeded', DEPENDENTS, unticked, getBlocked(DEPENDENTS, unticked), ticked(unticked))

describe('downstream', () => {
  test('an instance is identified by its job and args in any order', () => {
    expect(instanceKey(id('a', {x: '1', y: '2'}))).toBe(instanceKey(id('a', {y: '2', x: '1'})))
    expect(instanceKey(id('a', {x: '1'}))).not.toBe(instanceKey(id('a', {x: '2'})))
    expect(instanceName(id('a', {x: '1', y: '2'}))).toBe('a(x=1, y=2)')
    expect(instanceName(id('a'))).toBe('a')
  })

  test('a group whose instances differ in state has no state', () => {
    const rows = getTreeRows([f, {...g, state: 'failure'}])
    expect(rows.map(row => row.state)).toEqual([null, 'error', 'failure'])
  })

  test('unticking blocks everything that depends on the row through any parent', () => {
    expect(ticked([])).toEqual(new Set([A, B, C, D, F, G]))
    expect(Array.from(getBlocked(DEPENDENTS, [A]))).toEqual([[C, A], [F, A], [G, A], [D, A]])
    expect(ticked([A])).toEqual(new Set([B]))
  })

  test('ticking back leaves rows under another unticked row unticked', () => {
    expect(ticked([A, B])).toEqual(new Set())
    expect(ticked([B])).toEqual(new Set([A, F, G]))
    expect(ticked([C])).toEqual(new Set([A, B, F, G]))
  })

  test('a row checkbox unticks and ticks its instance', () => {
    const box = checkbox([a], [])
    expect(box).toMatchObject({checked: true, indeterminate: false, disabled: false, tick: false})
    expect(clickCheckbox([], box)).toEqual([A])
    expect(clickCheckbox([A, B], checkbox([a], [A, B]))).toEqual([B])
    expect(checkbox([c], [A])).toMatchObject({checked: false, disabled: true})
    expect(checkbox([e], [])).toMatchObject({checked: false, disabled: true})
  })

  test('a group checkbox ticks and unticks all the instances the server includes', () => {
    expect(clickCheckbox([], checkbox([f, g], []))).toEqual([F, G])
    // g depends on f, which doesn't stop the group from ticking both
    const partly = checkbox([f, g], [F])
    expect(partly).toMatchObject({checked: false, indeterminate: false, disabled: false, tick: true})
    expect(clickCheckbox([F, B], partly)).toEqual([B])
    expect(checkbox([f, g], [G])).toMatchObject({checked: false, indeterminate: true, tick: true})
    expect(checkbox([f, g], [A])).toMatchObject({disabled: true})
    // partly ticked next to an instance the server leaves out
    const mixed = checkbox([f, e], [])
    expect(mixed).toMatchObject({checked: false, indeterminate: true, tick: false})
    expect(clickCheckbox([], mixed)).toEqual([F])
  })

  test('ticked instances are counted under every row above them, past a loop', () => {
    const rows = getTreeRows(INSTANCES)
    const group = rows.find(row => row.members.length > 1).key
    expect(getTickedBelow(rows, ticked([G]))).toMatchObject({[A]: 1, [B]: 2, [C]: 1, [group]: 1, [E]: 0})
    const loop = [{key: 'x', parent: 'y'}, {key: 'y', parent: 'x'}]
    expect(getTickedBelow(loop, new Set())).toEqual({x: 0, y: 0})
  })
})
