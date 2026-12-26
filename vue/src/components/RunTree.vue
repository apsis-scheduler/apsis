<template lang="pug">
div.tree
  div.controls
    label
      | Filter jobs:
      //- the box itself only emits on enter or on leaving it
      SearchInput(v-model="filter" @input.native="filter = $event.target.value")
    button(:disabled="filtering" @click="setAll(true)") Expand All
    button(:disabled="filtering" @click="setAll(false)") Collapse All

  div.none(v-if="filtering && items.length === 0") No jobs match.
  ul
    li(
      v-for="item in items.slice(0, limit)"
      :key="item.row.key"
      :style="{ paddingLeft: item.depth * 24 + 'px' }"
    )
      button.toggle(
        v-if="item.below > 0 && !filtering"
        :aria-label="(item.open ? 'Collapse ' : 'Expand ') + item.row.job_id"
        @click="toggle(item.row.key)"
      )
        TriangleIcon(:direction="item.open ? 'down' : 'right'")
      span.toggle(v-else)
      div.content
        slot(name="row" :row="item.row" :open="item.open")
      span.below.muted {{ item.open ? '' : item.below + ' below' }}

</template>

<script>
import { fromPairs, groupBy, map, some, sumBy } from 'lodash'

import TriangleIcon from '@/components/icons/TriangleIcon'
import SearchInput from '@/components/SearchInput'
import { matchKeywords } from '@/runs'

// with more rows than this, rows start closed below the top level
const OPEN_ROWS_LIMIT = 50
// rows drawn ahead of the rest on expand all
const FIRST_ROWS = 50

export default {
  name: 'RunTree',
  props: {
    // `{key, parent, job_id}` objects with any other fields the row slot shows,
    // where `parent` is the key of the row this one sits under, if any, and a
    // `folded` row starts closed
    rows: {type: Array, required: true},
  },

  components: {
    SearchInput,
    TriangleIcon,
  },

  data() {
    const openByDefault = this.rows.length <= OPEN_ROWS_LIMIT
    const folded = this.rows.filter(row => openByDefault && row.folded)
    return {
      filter: '',
      // most rows to draw for now
      limit: Infinity,
      openByDefault,
      // keys of the rows opened or closed one at a time
      toggled: fromPairs(folded.map(row => [row.key, true])),
    }
  },

  computed: {
    filtering() {
      return this.filter.trim() !== ''
    },

    // top level nodes, each with the nodes under it, the number of rows under
    // it not counting folded ones, and whether it or any of those passes the filter
    nodes() {
      const keys = new Set(this.rows.map(row => row.key))
      const children = groupBy(this.rows, row => keys.has(row.parent) ? row.parent : '')
      const words = this.filter.toLowerCase().split(' ')

      const toNode = row => {
        const nodes = map(children[row.key], toNode)
        return {
          row,
          children: nodes,
          below: sumBy(nodes, node => node.below + (node.row.folded ? 0 : 1)),
          match: matchKeywords(words, row.job_id.toLowerCase()) || some(nodes, 'match'),
        }
      }

      return map(children[''], toNode)
    },

    // rows to show in order
    items() {
      const items = []
      const add = (node, depth) => {
        if (!node.match)
          return
        const { row, below } = node
        const open = below === 0 || this.filtering || this.openByDefault !== Boolean(this.toggled[row.key])
        items.push({row, depth, below, open})
        if (open)
          node.children.forEach(child => add(child, depth + 1))
      }
      this.nodes.forEach(node => add(node, 0))
      return items
    },
  },

  methods: {
    toggle(key) {
      this.$set(this.toggled, key, !this.toggled[key])
    },

    // opens or closes every row
    setAll(open) {
      // draws as many rows as show now, so that the page doesn't shrink, then the rest
      this.limit = Math.max(FIRST_ROWS, this.items.length)
      this.openByDefault = open
      this.toggled = {}
      // the timeout runs once the frame with the first rows is on screen
      window.requestAnimationFrame(() => window.setTimeout(() => { this.limit = Infinity }))
    },
  },
}
</script>

<style lang="scss" scoped>
@import '@/styles/vars.scss';

.tree {
  max-width: 80em;
}

.controls {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 8px;
  margin-bottom: 8px;

  label {
    display: inline-flex;
    align-items: center;
    gap: 1ch;
    margin-right: auto;
  }

  button {
    height: 28px;
  }
}

ul {
  list-style: none;
  margin: 0;
  padding: 0;
}

li {
  display: flex;
  align-items: center;
  min-height: 30px;
  border-bottom: 1px solid $apsis-grid-color;

  &:hover {
    background-color: $global-hover-background;
  }
}

.none {
  color: $global-light-color;
}

.toggle {
  flex: none;
  width: 24px;
  padding: 0;
  border: none;
  background: none;
}

.content {
  flex: 1;
  min-width: 0;
}

.below {
  flex: none;
  width: 12ch;
  text-align: right;
}

// on a narrow screen a deep row eats into its indent to keep its content readable, the arrow
// stays on the first line and the count of a closed row goes under the content
@media (max-width: 600px) {
  li {
    display: grid;
    grid-template-columns: 24px minmax(18ch, 1fr);
    // lets a row too wide for its indent stick out to the left
    justify-content: end;
  }

  .toggle {
    align-self: start;
    margin-top: 3px;
  }

  .below {
    grid-column: 2;
    width: auto;
  }
}
</style>
