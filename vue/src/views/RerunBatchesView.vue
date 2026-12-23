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
        th Choice
        th Runs
        th States
    tbody
      tr(v-for="batch in batches" :key="batch.id")
        td: router-link.run-link(
          :to="{ name: 'rerun-batch', params: { batch_id: batch.id } }"
        ) {{ batch.id }}
        td: JobWithArgs(:job-id="batch.first.job_id" :args="batch.first.args")
        td: Timestamp(v-if="batch.header.time" :time="batch.header.time")
        td {{ batch.header.user }}
        td {{ CHOICE_NAMES[batch.header.choice] || batch.header.choice }}
        td {{ batch.count }}
        td
          .counts.row-centered
            span.row-centered(v-for="state in sortStates(Object.keys(batch.counts))" :key="state")
              | {{ batch.counts[state] }}&nbsp;
              State(:state="state" name)

</template>

<script>
import { countBy, groupBy, map, sortBy } from 'lodash'

import JobWithArgs from '@/components/JobWithArgs'
import State from '@/components/State'
import Timestamp from '@/components/Timestamp'
import { CHOICE_NAMES, sortStates } from '@/runs'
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
      CHOICE_NAMES,
      store,
    }
  },

  created() {
    setSummaryScope(BATCHES_SCOPE)
  },

  computed: {
    // a row for each batch whose first run is loaded, newest first
    batches() {
      const runs = this.store.state.runs
      const inBatches = Array.from(runs.values()).filter(run => run.rerun_batch)
      const batches = map(groupBy(inBatches, run => run.rerun_batch.id), (batchRuns, id) => {
        // the number in the id is the number of the batch's first run
        const first = runs.get('r' + id.slice(1))
        return {
          id,
          first,
          header: (first && first.rerun_batch) || {},
          count: batchRuns.length,
          counts: countBy(batchRuns, 'state'),
        }
      })
      return sortBy(batches.filter(batch => batch.first), batch => -batch.id.slice(1))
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
