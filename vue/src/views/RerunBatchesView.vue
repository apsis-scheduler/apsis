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
        td: JobWithArgs(:job-id="batch.first.job_id" :args="batch.first.args")
        td: Timestamp(:time="batch.time")
        td {{ batch.user }}
        td
          .counts.row-centered
            span.row-centered(v-for="state in sortStates(Object.keys(batch.counts))" :key="state")
              | {{ batch.counts[state] }}&nbsp;
              State(:state="state" name)

</template>

<script>
import { countBy, groupBy, sortBy } from 'lodash'

import JobWithArgs from '@/components/JobWithArgs'
import State from '@/components/State'
import Timestamp from '@/components/Timestamp'
import { sortStates } from '@/runs'
import store from '@/store'
import { BATCHES_SCOPE, setSummaryScope } from '@/summary.js'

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
    }
  },

  created() {
    setSummaryScope(BATCHES_SCOPE)
  },

  computed: {
    // a row for each batch whose first run is loaded, newest first
    batches() {
      const runs = Array.from(this.store.state.runs.values()).filter(run => run.rerun_batch)
      const groups = groupBy(runs, 'rerun_batch.id')
      // only the first run of a batch has the time the batch started
      const first = runs.filter(run => run.rerun_batch.time)
      return sortBy(first, run => -run.rerun_batch.id.slice(1)).map(run => ({
        ...run.rerun_batch,
        first: run,
        counts: countBy(groups[run.rerun_batch.id], 'state'),
      }))
    },
  },

  methods: {
    sortStates,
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
</style>
