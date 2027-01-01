import {
  countBy, difference, flatMap, groupBy, intersection, isEmpty, isEqual, keyBy, map, orderBy,
  sortBy, sumBy, toPairs, union, uniq, uniqWith,
} from 'lodash'

import { isComplete, joinArgs } from '@/runs'

// each instance below is `{job_id, args, state, parents, choices}` from the
// downstream tree of a run, and `parents` are `{job_id, args}`

// shown for why the server leaves an instance out
const REASONS = {
  'in-flight': 'in flight',
  'never': 'never rerun in bulk',
  'cycle': 'in a dependency cycle',
}

// most job names a hover lists
const MAX_HOVER_JOBS = 8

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
 * Returns the lines of a hover naming `jobs`, cut short if there are many.
 *
 * @param {string[]} jobs
 * @returns {string[]}
 */
export function getHoverLines(jobs) {
  const more = jobs.length - MAX_HOVER_JOBS
  return more > 0 ? [...jobs.slice(0, MAX_HOVER_JOBS), 'and ' + more + ' more'] : jobs
}

/**
 * Returns a line naming the job of `instances`, or counting their jobs if there are several.
 *
 * @param {{job_id: string}[]} instances
 * @param {string} verb
 * @param {string} tail - ends the line for one job
 * @param {string} severalTail - ends the line for several
 * @returns {{text: string, jobs: string[]}} where `jobs` are the lines of the hover behind a count
 */
function jobsNote(instances, verb, tail, severalTail = tail) {
  const jobs = uniq(instances.map(instance => instance.job_id))
  if (jobs.length === 1)
    return {text: verb + ' ' + jobs[0] + tail, jobs: []}
  return {text: verb + ' ' + jobs.length + ' jobs' + severalTail, jobs: getHoverLines(jobs)}
}

/**
 * Returns the line under each instance that can't be ticked, by instance key.
 *
 * @param {Object[]} instances
 * @param {string} choice
 * @param {string[]} unticked
 * @param {Map<string, string>} blocked - from `getBlocked`
 * @returns {Object<string, {text: string, jobs: string[]}>}
 */
export function getReasons(instances, choice, unticked, blocked) {
  const byKey = keyBy(instances, instanceKey)
  const needs = parents => jobsNote(parents, 'needs', '', ' that aren\'t being rerun')
  const notRerun = parent => {
    const key = instanceKey(parent)
    return (blocked.has(key) || unticked.includes(key)) && byKey[key].choices[choice].included
  }
  const reasons = {}
  for (const instance of instances) {
    const key = instanceKey(instance)
    const { included, reason, parent } = instance.choices[choice]
    if (included) {
      if (blocked.has(key)) {
        const parents = instance.parents.filter(notRerun)
        // name the row the user unticked if no parent is left to name
        reasons[key] = needs(parents.length > 0 ? parents : [byKey[blocked.get(key)]])
      }
    }
    else if (reason === 'needs-parent')
      reasons[key] = needs([parent])
    else if (reason in REASONS)
      reasons[key] = {text: REASONS[reason], jobs: []}
  }
  return reasons
}

/**
 * Returns the line for what an instance waits on outside the tree, if anything.
 *
 * @param {{waits_on: (Array<{job_id: string}>|undefined)}} instance - an older server sends no
 *   `waits_on`
 * @returns {{text: string, jobs: string[]}|undefined}
 */
export function getWaitNote({waits_on}) {
  return isEmpty(waits_on) ? undefined : jobsNote(waits_on, 'waits on', ' outside this rerun')
}

/**
 * Returns the line summing up what the rerun waits on outside the tree, if anything.
 *
 * @param {?{waits_on: (Array<{job_id: string}>|undefined)}} root - the run, if it's rerun
 * @param {Object[]} instances
 * @param {Set<string>} ticked - from `getTicked`
 * @returns {{text: string, jobs: {job_id: string, count: number}[]}|undefined} where `count` is the
 *   number of runs waiting on the job
 */
export function getWaitSummary(root, instances, ticked) {
  const own = root && !isEmpty(root.waits_on) ? [root] : []
  const dependents = instances.filter(i => !isEmpty(i.waits_on) && ticked.has(instanceKey(i)))
  const runs = [...own, ...dependents]
  if (runs.length === 0)
    return undefined
  const counts = countBy(flatMap(runs, run => uniq(run.waits_on.map(i => i.job_id))))
  const jobs = orderBy(
    map(counts, (count, job_id) => ({job_id, count})), ['count', 'job_id'], ['desc', 'asc'])
  const subject = dependents.length === 0 ? 'This run waits'
    : runs.length === 1 ? '1 run waits' : runs.length + ' runs wait'
  const noun = jobs.length === 1 ? ' job' : ' jobs'
  return {text: subject + ' on ' + jobs.length + noun + ' outside this rerun', jobs}
}

/**
 * Returns the line under each row whose instances all have the same one, by row key.
 *
 * @param {{key: string, state: ?string, members: Object[]}[]} rows - from `getTreeRows`
 * @param {Object<string, {text: string, jobs: string[]}>} notes - by instance key
 * @returns {Object<string, {text: string, jobs: string[]}>}
 */
export function getRowReasons(rows, notes) {
  const shared = {}
  for (const {key, state, members} of rows) {
    const [note, ...others] = uniqWith(members.map(member => notes[instanceKey(member)]), isEqual)
    if (!note || others.length > 0)
      continue
    // an unfinished state label already says the run is in flight
    if (note.text === REASONS['in-flight'] && state && !isComplete(state))
      continue
    shared[key] = note
  }
  return shared
}
