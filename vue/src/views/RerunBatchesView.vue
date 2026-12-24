<template lang="pug">
div
  h1 Batches

  div(v-if="store.state.scopeLoading") Loading batches.
  div(v-else-if="batches.length === 0") No rerun batches.
  table.widetable(v-else)
    thead
      tr
        th Batch
        th Job
        th Started
        th By
        th States
    tbody
      tr(v-for="batch in batches" :key="batch.id")
        td: router-link.run-link(
          :to="{ name: 'rerun-batch', params: { batch_id: batch.id } }"
        ) {{ batch.id }}
        td: div.wrap-job: JobWithArgs(:job-id="batch.job_id" :args="batch.args")
        td: Timestamp(:time="batch.time")
        td {{ batch.user }}
        td
          .counts.row-centered
            span.row-centered(v-for="state in sortStates(Object.keys(batch.counts))" :key="state")
              | {{ batch.counts[state] }}&nbsp;
              State(:state="state" name)

  button.older(v-if="more && !store.state.scopeLoading" :disabled="loading" @click="showOlder")
    | {{ loading ? 'Loading...' : 'Show older' }}

</template>

<script>
import { countBy, groupBy, last, map, maxBy, sortBy, sum, values } from 'lodash'

import * as api from '@/api'
import JobWithArgs from '@/components/JobWithArgs'
import State from '@/components/State'
import Timestamp from '@/components/Timestamp'
import { sortStates } from '@/runs'
import store from '@/store'
import { BATCHES_SCOPE, setSummaryScope } from '@/summary.js'

// no batch has a number this high
const PAST_ALL_BATCHES = 'b999999999999999999'

export default {
  name: 'RerunBatchesView',

  components: {
    JobWithArgs,
    State,
    Timestamp,
  },

  data() {
    return {
      store,
      // batches read from the server
      older: [],
      // the next page has the batches below this one, at first all of them
      before: PAST_ALL_BATCHES,
      // false once the server has no older batches
      more: true,
      loading: false,
    }
  },

  created() {
    setSummaryScope(BATCHES_SCOPE)
  },

  computed: {
    // a row for each batch whose first run is loaded or that was read as older, newest first
    batches() {
      const runs = Array.from(this.store.state.runs.values()).filter(run => run.rerun_batch)
      const groups = groupBy(runs, 'rerun_batch.id')
      // only the first run of a batch has the time the batch started
      const first = runs.filter(run => run.rerun_batch.time)
      const live = first.map(run => ({
        // for a header without the job of the run the batch was started from
        job_id: run.job_id,
        args: run.args,
        ...run.rerun_batch,
        counts: countBy(groups[run.rerun_batch.id], 'state'),
      }))
      // a loaded row may not count all its runs, so an older row which counts more of them wins
      const rows = map(groupBy(live.concat(this.older), 'id'),
        same => maxBy(same, batch => sum(values(batch.counts))))
      return sortBy(rows, batch => -batch.id.slice(1))
    },
  },

  methods: {
    sortStates,

    /**
     * Reads pages of older batches until one has a batch not shown or there are no more.
     *
     * @returns {Promise<void>}
     */
    async showOlder() {
      this.loading = true
      let url
      try {
        // the first pages may have only batches shown already, since a loaded one can be older
        // than one that isn't loaded
        let found = false
        while (!found && this.more) {
          url = api.getRerunBatchesUrl(this.before)
          const response = await fetch(url)
          if (!response.ok) {
            store.state.errors.push('fetch ' + url + ' ' + response.status + ' ' + await response.text())
            break
          }
          const { batches, more } = await response.json()
          const shown = new Set(map(this.batches, 'id'))
          this.older = this.older.concat(batches)
          // a page with no batches can't move the cursor on
          this.more = more && batches.length > 0
          if (this.more)
            this.before = last(batches).id
          found = batches.some(batch => !shown.has(batch.id))
        }
      }
      catch (err) {
        store.state.errors.push('fetch ' + url + ' ' + err)
      }
      this.loading = false
    },
  },
}
</script>

<style lang="scss" scoped>
th, td {
  text-align: left;
  vertical-align: baseline;
}

.counts {
  flex-wrap: wrap;
  gap: 4px 2ch;
}

.older {
  margin-top: 1rem;
}

// on a narrow screen the job and the states of a batch go on their own lines
@media (max-width: 900px) {
  table, tbody {
    display: block;
  }

  thead {
    display: none;
  }

  tr {
    display: flex;
    flex-wrap: wrap;
    padding-bottom: 8px;
  }

  // a cell which starts a line lines up with the batch id
  table.widetable td {
    padding-left: 2px;
  }

  td:nth-child(2), td:nth-child(5) {
    width: 100%;
    order: 1;
  }
}
</style>
