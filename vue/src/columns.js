import { sum } from 'lodash'

const KEY = 'apsis.runsList.columnWidths'

// default pixel widths, where "arg" covers the column of every single arg
const DEFAULT_WIDTHS = {
  job: 240,
  args: 160,
  arg: 160,
  run: 100,
  state: 72,
  group: 115,
  schedule: 150,
  start: 150,
  elapsed: 90,
  stop: 150,
  operations: 110,
}

export const MIN_WIDTH = 40

// least width of a column that takes the spare room
export const STRETCH_MIN_WIDTH = 120

/**
 * Loads saved column widths, or none if storage is unavailable or invalid.
 *
 * @returns {Object<string, number>} widths by column name
 */
export function loadWidths() {
  try {
    return JSON.parse(localStorage.getItem(KEY)) || {}
  } catch (e) {
    return {}
  }
}

/**
 * Saves column widths, ignoring storage errors.
 *
 * @param {Object<string, number>} widths - widths by column name
 */
export function saveWidths(widths) {
  try {
    localStorage.setItem(KEY, JSON.stringify(widths))
  } catch (e) {
    // storage is full or disabled
  }
}

/**
 * Returns the width of `column`, the saved one if any else its default.
 *
 * @param {Object<string, number>} widths - saved widths by column name
 * @param {string} column - column name, e.g. "job" or "arg:date"
 */
export function columnWidth(widths, column) {
  return widths[column] || DEFAULT_WIDTHS[column.startsWith('arg:') ? 'arg' : column]
}

// job and args columns share the room the others leave until they get a saved width
function stretches(widths, column) {
  return !widths[column] && (column === 'job' || column === 'args' || column.startsWith('arg:'))
}

/**
 * Lays out the table, scaling every column up together when the box has room to spare.
 *
 * @param {string[]} columns - column names in order
 * @param {Object<string, number>} widths - saved widths by column name
 * @param {number} box - width of the box around the table
 * @returns {{width: number, stretching: boolean, cols: Array<?number>}} table width, whether the
 *   table grows past it to fill the box, and each column's width or null for one that stretches
 */
export function layoutColumns(columns, widths, box) {
  const bases = columns.map(column => columnWidth(widths, column))
  const total = sum(bases)
  if (box >= total)
    return {width: box, stretching: false, cols: bases.map(base => base * box / total)}
  const cols = columns.map((column, i) => stretches(widths, column) ? null : bases[i])
  // least width of the table, which stretched columns can shrink down to
  const width = sum(cols.map(col => col || STRETCH_MIN_WIDTH))
  return {width, stretching: cols.includes(null), cols}
}

/**
 * Returns the width to save so a column is drawn `width` wide beside columns whose widths sum to `others`.
 */
export function savedWidth(width, others, box) {
  return width < box - others ? width * others / (box - width) : width
}

/**
 * Returns the width of a column dragged `dx` pixels from `start` wide.
 */
export function dragWidth(start, dx) {
  return Math.max(MIN_WIDTH, Math.round(start + dx))
}
