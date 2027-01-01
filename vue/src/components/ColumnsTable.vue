<script>
/**
 * Returns the row at one end of the table which moves past it, or null without one.
 *
 * @param {'earlier' | 'later'} direction
 * @param {?{stopped: (boolean|undefined), time: (string|undefined)}} edge - null when no rows
 *   lie past it, `stopped` when the server looked up to `time` without finding any
 * @param {function(string, Object, Array): Object} h - creates a vnode
 * @param {number} span - the number of columns
 * @param {function(): void} click
 * @returns {?Object} a vnode
 */
function edgeRow(direction, edge, h, span, click) {
  if (!edge)
    return null
  const earlier = direction === 'earlier'
  const name = earlier ? 'Earlier' : 'Later'
  // says more rows lie past an edge, or how far the server looked there without finding any
  const note = !edge.stopped ? `more ${direction} rows`
    : earlier ? `no earlier rows back to ${edge.time}` : `no later rows up to ${edge.time}`
  return h('tr', [
    h('td', {staticClass: 'note', attrs: {colspan: span}}, [
      note,
      h('button', {on: {click}}, [edge.stopped ? `Look ${direction}` : name]),
    ]),
  ])
}

// functional so that its elements take the styles of the component which uses it
export default {
  name: 'ColumnsTable',
  functional: true,

  props: {
    // objects of {name, cls, label}
    columns: {type: Array, required: true},
    // the widths and table width the column layout gives
    layout: {type: Object, required: true},
    // if true, the table scrolls in a pane up to as tall as the window
    pane: {type: Boolean, default: false},
    tableClass: {type: String, default: null},
    // a line to show in place of the rows, null when there are rows
    note: {type: String, default: null},
    // true when the rows run from earliest to latest
    asc: {type: Boolean, default: false},
    // the edge rows, each null when no rows lie past it
    earlier: {type: Object, default: null},
    later: {type: Object, default: null},
  },

  render(h, { props, listeners, children }) {
    const { columns, layout, note } = props
    const span = columns.length
    const edge = direction =>
      edgeRow(direction, props[direction], h, span, () => listeners[direction]())

    return h('div', {staticClass: 'runlist', class: {pane: props.pane}, ref: 'box'}, [
      h('table', {
        staticClass: 'runlist',
        class: props.tableClass,
        style: {width: layout.width + 'px', minWidth: layout.stretching ? '100%' : null},
        ref: 'table',
      }, [
        h('colgroup', columns.map((column, i) => h('col', {
          key: column.name,
          style: layout.cols[i] === null ? null : {width: layout.cols[i] + 'px'},
        }))),

        h('thead', [
          h('tr', columns.map((column, i) => h('th', {
            key: column.name,
            class: column.cls,
            attrs: {title: column.label},
          }, [
            column.label,
            h('span', {
              staticClass: 'col-resizer',
              on: {
                mousedown: event => {
                  event.preventDefault()
                  listeners.resize(column.name, i, event)
                },
                dblclick: () => listeners.reset(column.name),
              },
            }),
          ]))),
        ]),

        h('tbody', [
          h('tr', [h('td', {staticClass: note ? 'note' : 'spacer', attrs: {colspan: span}}, [note])]),
          edge(props.asc ? 'earlier' : 'later'),
          children,
          edge(props.asc ? 'later' : 'earlier'),
        ]),
      ]),
    ])
  },
}
</script>

<style lang="scss">
// the table scrolls sideways on its own instead of the whole page
div.runlist {
  overflow-x: auto;

  &.pane {
    overflow: auto;
    // the page scrolls the filters away and then the pane fills the window
    max-height: calc(100vh - 1rem);
    // keeps the operations menu next to its row when scrolled
    position: relative;

    thead {
      top: 0;
      z-index: 1;
      background: white;
    }
  }
}

// one arg per line, wrapping within the column
table.runlist .col-args .run-arg {
  display: block;
  max-width: 100%;
  line-height: 1.4;

  & + .run-arg {
    margin-left: 0;
  }

  .eq {
    margin: 0 0.3em;
  }

  .arg {
    white-space: normal;
  }
}
</style>
