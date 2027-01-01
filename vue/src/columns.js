import { map, sum } from 'lodash'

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
  batch: 100,
  started: 150,
  by: 100,
  states: 220,
}

export const MIN_WIDTH = 40

// least width of a column that takes the spare room
export const STRETCH_MIN_WIDTH = 120

/**
 * Loads saved column widths, or none if storage is unavailable or invalid.
 *
 * @param {string} key - the storage name of one table's widths
 * @returns {Object<string, number>} widths by column name
 */
export function loadWidths(key) {
  try {
    return JSON.parse(localStorage.getItem(key)) || {}
  } catch (e) {
    return {}
  }
}

/**
 * Saves column widths, ignoring storage errors.
 *
 * @param {string} key - the storage name of one table's widths
 * @param {Object<string, number>} widths - widths by column name
 */
export function saveWidths(key, widths) {
  try {
    localStorage.setItem(key, JSON.stringify(widths))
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

/**
 * Returns the mixin which sizes the columns of a component's `ColumnsTable`.
 *
 * The component has `columns`, an array of `{name, cls, label}`.
 *
 * @param {string} key - the storage name of the table's widths
 * @returns {Object} a Vue mixin
 */
export function columnsMixin(key) {
  return {
    data() {
      return {
        widths: loadWidths(key),
        // width of the box the table sits in, zero until measured
        boxWidth: 0,
      }
    },

    computed: {
      layout() {
        return layoutColumns(map(this.columns, 'name'), this.widths, this.boxWidth)
      },
    },

    mounted() {
      // the box resizes with the window and when a scrollbar comes or goes
      this.boxObserver = new ResizeObserver(entries => { this.boxWidth = entries[0].contentRect.width })
      this.boxObserver.observe(this.$refs.box)
    },

    beforeDestroy() {
      this.boxObserver.disconnect()
    },

    methods: {
      colWidth(column) {
        return columnWidth(this.widths, column)
      },

      // sizes the dom while dragging so rows don't rerender then saves the width on release
      startResize(column, index, event) {
        const table = this.$refs.table
        const cols = table.querySelector('colgroup').children
        const handle = event.currentTarget
        const x = event.clientX
        const names = map(this.columns, 'name')
        // a column starts from the width it is drawn at
        const start = Math.round(this.layout.cols[index] || handle.parentElement.offsetWidth || this.colWidth(column))
        const others = sum(names.map(this.colWidth)) - this.colWidth(column)
        const draw = layout => {
          table.style.width = layout.width + 'px'
          table.style.minWidth = layout.stretching ? '100%' : ''
          layout.cols.forEach((width, i) => { cols[i].style.width = width === null ? '' : width + 'px' })
        }
        let width = start
        // the width to save, which draws the column as wide as it was dragged
        const saved = () => savedWidth(width, others, this.boxWidth)
        const move = e => {
          width = dragWidth(start, e.clientX - x)
          // the other columns share the rest of the box
          draw(layoutColumns(names, {...this.widths, [column]: saved()}, this.boxWidth))
        }
        const up = () => {
          window.removeEventListener('mousemove', move)
          window.removeEventListener('mouseup', up)
          table.classList.remove('resizing')
          handle.classList.remove('active')
          if (width !== start) {
            // keeps widths other tabs saved
            this.widths = {...loadWidths(key), [column]: saved()}
            saveWidths(key, this.widths)
          }
          else
            draw(this.layout)
        }
        table.classList.add('resizing')
        handle.classList.add('active')
        window.addEventListener('mousemove', move)
        window.addEventListener('mouseup', up)
      },

      resetWidth(column) {
        const widths = loadWidths(key)
        delete widths[column]
        this.widths = widths
        saveWidths(key, widths)
      },
    },
  }
}
