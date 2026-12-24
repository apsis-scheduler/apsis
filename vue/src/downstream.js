import {
  difference, flatMap, groupBy, intersection, keyBy, sortBy, sumBy, toPairs, union, uniq,
} from 'lodash'

import { joinArgs } from '@/runs'

// each instance below is `{job_id, args, state, parents, choices}` from the
// downstream tree of a run, and `parents` are `{job_id, args}`

// shown for why the server leaves an instance out
const REASONS = {
  'in-flight': 'in flight',
  'never': 'rerun: never',
  'succeeded': 'succeeded',
  'cycle': 'in a dependency cycle',
}

/**
 * Returns a key identifying a job instance.
 *
 * @param {{job_id: string, args: Object<string, string>}} instance
 * @returns {string}
 */
export function instanceKey({job_id, args}) {
  return JSON.stringify([job_id, sortBy(toPairs(args), 0)])
}

/**
 * Returns the job of an instance with its args, as text.
 *
 * @param {{job_id: string, args: Object<string, string>}} instance
 * @returns {string}
 */
export function instanceName({job_id, args}) {
  const text = joinArgs(args)
  return text ? job_id + '(' + text + ')' : job_id
}

/**
 * Returns `RunTree` rows for instances, grouping those of one job under one row.
 *
 * @param {Object[]} instances
 * @returns {{key: string, parent: string, job_id: string, state: ?string, members: Object[], folded: (boolean|undefined)}[]}
 */
export function getTreeRows(instances) {
  const rows = instances.map(instance => ({
    key: instanceKey(instance),
    parent: instanceKey(instance.parents[0]),
    job_id: instance.job_id,
    state: instance.state,
    members: [instance],
  }))
  const siblings = groupBy(rows, row => JSON.stringify([row.parent, row.job_id]))

  return flatMap(siblings, (group, id) => {
    if (group.length === 1)
      return group
    const key = 'group ' + id
    const { parent, job_id } = group[0]
    const states = uniq(group.map(row => row.state))
    const state = states.length === 1 ? states[0] : null
    const members = flatMap(group, 'members')
    return [
      {key, parent, job_id, state, members, folded: true},
      ...group.map(row => ({...row, parent: key})),
    ]
  })
}

/**
 * Returns the keys of the instances that depend directly on each instance key.
 *
 * @param {Object[]} instances
 * @returns {Map<string, string[]>}
 */
export function getDependentKeys(instances) {
  const links = flatMap(instances, instance => instance.parents.map(
    parent => ({parent: instanceKey(parent), key: instanceKey(instance)})
  ))
  return new Map(toPairs(groupBy(links, 'parent')).map(
    ([parent, group]) => [parent, group.map(link => link.key)]
  ))
}

/**
 * Returns the keys below an unticked key, each mapped to the unticked key above it.
 *
 * @param {Map<string, string[]>} dependents - from `getDependentKeys`
 * @param {string[]} unticked - keys unticked by the user
 * @returns {Map<string, string>}
 */
export function getBlocked(dependents, unticked) {
  const blocked = new Map()
  for (const above of unticked) {
    const pending = [above]
    while (pending.length > 0)
      for (const key of dependents.get(pending.pop()) || [])
        if (!blocked.has(key)) {
          blocked.set(key, above)
          pending.push(key)
        }
  }
  return blocked
}

/**
 * Returns the keys of the instances to rerun.
 *
 * @param {Object[]} instances
 * @param {string} choice - `not-succeeded` or `everything`
 * @param {string[]} unticked
 * @param {Map<string, string>} blocked - from `getBlocked`
 * @returns {Set<string>}
 */
export function getTicked(instances, choice, unticked, blocked) {
  const keys = instances.filter(i => i.choices[choice].included).map(instanceKey)
  return new Set(difference(keys, unticked).filter(key => !blocked.has(key)))
}

/**
 * Returns the checkbox of a row standing for `members`.
 *
 * @param {Object[]} members - the instances of the row
 * @param {string} choice
 * @param {Map<string, string[]>} dependents
 * @param {string[]} unticked
 * @param {Map<string, string>} blocked
 * @param {Set<string>} ticked - from `getTicked`
 * @returns {{keys: string[], checked: boolean, indeterminate: boolean, disabled: boolean, tick: boolean}}
 *   where a click ticks `keys` if `tick` is true and unticks them otherwise
 */
export function getCheckbox(members, choice, dependents, unticked, blocked, ticked) {
  const keys = members.filter(i => i.choices[choice].included).map(instanceKey)
  // unticked members of a group don't stop its box from ticking them again
  const above = keys.length > 1 && intersection(keys, unticked).length > 0
    ? getBlocked(dependents, difference(unticked, keys))
    : blocked
  const tickable = keys.filter(key => !above.has(key))
  const count = keys.filter(key => ticked.has(key)).length
  return {
    keys,
    checked: count === members.length,
    indeterminate: count > 0 && count < members.length,
    disabled: tickable.length === 0,
    tick: !tickable.every(key => ticked.has(key)),
  }
}

/**
 * Returns the unticked keys after a click on a checkbox.
 *
 * @param {string[]} unticked
 * @param {{keys: string[], tick: boolean}} checkbox - from `getCheckbox`
 * @returns {string[]}
 */
export function clickCheckbox(unticked, {keys, tick}) {
  return tick ? difference(unticked, keys) : union(unticked, keys)
}

/**
 * Returns the instances to include in a rerun.
 *
 * @param {Object[]} instances
 * @param {Set<string>} ticked - from `getTicked`
 * @returns {{job_id: string, args: Object<string, string>}[]}
 */
export function getInclude(instances, ticked) {
  return instances
    .filter(i => ticked.has(instanceKey(i)))
    .map(({job_id, args}) => ({job_id, args}))
}

/**
 * Returns the number of ticked instances under each row, by row key.
 *
 * @param {{key: string, parent: string}[]} rows - from `getTreeRows`
 * @param {Set<string>} ticked - from `getTicked`
 * @returns {Object<string, number>}
 */
export function getTickedBelow(rows, ticked) {
  const children = groupBy(rows, 'parent')
  const below = {}
  const count = key => {
    if (!(key in below)) {
      // set before going down, so that a loop of parents ends
      below[key] = 0
      below[key] = sumBy(children[key], child => count(child.key) + (ticked.has(child.key) ? 1 : 0))
    }
    return below[key]
  }
  for (const {key} of rows)
    count(key)
  return below
}

/**
 * Returns the line under each instance that can't be ticked, by instance key.
 *
 * @param {Object[]} instances
 * @param {string} choice
 * @param {Map<string, string>} blocked
 * @returns {Object<string, string>}
 */
export function getReasons(instances, choice, blocked) {
  const byKey = keyBy(instances, instanceKey)
  const needs = instance => 'needs ' + instanceName(instance) + ', which isn\'t being rerun'
  const reasons = {}
  for (const instance of instances) {
    const key = instanceKey(instance)
    const { included, reason, parent } = instance.choices[choice]
    if (!included)
      reasons[key] = reason === 'needs-parent' ? needs(parent) : REASONS[reason]
    else if (blocked.has(key))
      reasons[key] = needs(byKey[blocked.get(key)])
  }
  return reasons
}

/**
 * Returns the line under each row whose instances all have the same one, by row key.
 *
 * @param {{key: string, members: Object[]}[]} rows - from `getTreeRows`
 * @param {Object<string, string>} reasons - from `getReasons`
 * @returns {Object<string, string>}
 */
export function getRowReasons(rows, reasons) {
  const shared = {}
  for (const {key, members} of rows) {
    const [reason, ...others] = uniq(members.map(member => reasons[instanceKey(member)]))
    if (reason && others.length === 0)
      shared[key] = reason
  }
  return shared
}
