<template lang="pug">
div
  div(v-if="batch")
    div.title
      | Rerun batch {{ batch_id }}
    div.subhead
      | {{ batch.creating ? 'rerunning' : 'reran' }} {{ CHOICE_NAMES[batch.choice] || 'dependents' }} of&nbsp;
      Run(:run-id="batch.run_id")
      | , started&nbsp;
      Timestamp(:time="batch.time")
      span(v-if="batch.user") &nbsp;by {{ batch.user }}

    div.counts.row-centered
      span.row-centered(v-for="state in sortStates(Object.keys(batch.counts))" :key="state")
        | {{ batch.counts[state] }}&nbsp;
        State(:state="state" name)
      button.cancel(v-if="cancellable" :disabled="cancelling" @click="confirming = true") Cancel
      button.rerun-failed(v-if="canRerunFailed" aria-haspopup="dialog" @click="openRerunPanel")
        | Rerun failed

    div.creating(v-if="batch.creating")
      | Creating runs, {{ lastRuns.size }} of {{ batch.planned }} so far.
    div.interrupted(v-if="batch.interrupted")
      | Apsis stopped while creating this batch.
      |  {{ lastRuns.size }} of {{ batch.planned }} planned runs exist.
    div.skipped(v-if="skipped !== null") Skipped {{ skipped }} {{ skipped === 1 ? 'run' : 'runs' }}.
    div.left-alone(v-if="leftAlone")
      span.tooltip.job-names(
        tabindex="0"
        role="img"
        :aria-label="leftAlone.text + ', ' + leftAlone.jobs.join(', ')"
      )
        div {{ leftAlone.text }}
        span.tooltiptext
          div(v-for="job_id in leftAlone.jobs" :key="job_id") {{ job_id }}

    Frame(title="Runs")
      RunTree(:rows="rows" :size="batch.planned")
        template(slot="row" slot-scope="{ row }")
          div.run-row.row-centered
            Run(:run-id="row.key")
            div.job.wrap-job
              JobWithArgs(:job-id="row.job_id" :args="row.run.args")
            State.state(:state="row.run.state" name)

  div.error-message(v-else-if="batch === undefined") No such rerun batch.

  //- the modal takes its own element out of the page, so the v-if goes on a wrapper
  div(v-if="confirming")
    ConfirmationModal(
      :message="'Skip the scheduled and waiting runs of rerun batch ' + batch_id + '?'"
      :ok="cancelBatch"
      :cancel="closeModal"
    )

  RerunPanel(
    v-if="rerunRun"
    :run="rerunRun"
    rerun-failed
    :tick-root="startFailed"
    @close="rerunRun = null"
  )

</template>

<script>
import { isEmpty, isEqual, keyBy, map, uniq, values } from 'lodash'

import * as api from '@/api'
import ConfirmationModal from '@/components/ConfirmationModal'
import Frame from '@/components/Frame'
import JobWithArgs from '@/components/JobWithArgs'
import RerunPanel from '@/components/RerunPanel'
import Run from '@/components/Run'
import RunTree from '@/components/RunTree'
import State from '@/components/State'
import Timestamp from '@/components/Timestamp'
import { getHoverLines, instanceKey } from '@/downstream'
import { POLL_INTERVAL, request, setTitle } from '@/page'
import { CHOICE_NAMES, isComplete, sortStates } from '@/runs'
import { setSummaryScope } from '@/summary.js'

export default {
  props: ['batch_id'],

  components: {
    ConfirmationModal,
    Frame,
    JobWithArgs,
    RerunPanel,
    Run,
    RunTree,
    State,
    Timestamp,
  },

  data() {
    return {
      CHOICE_NAMES,
      // null until first read, undefined if there's no such batch
      batch: null,
      confirming: false,
      // true while a cancel request is in flight
      cancelling: false,
      // number of runs the last cancel skipped
      skipped: null,
      // the run the rerun panel is open on
      rerunRun: null,
    }
  },

  computed: {
    // the line on the dependents creating the batch left alone, if any
    leftAlone() {
      const { changed } = this.batch
      if (isEmpty(changed))
        return null
      const text = changed.length === 1
        ? '1 dependent was left alone since it changed.'
        : changed.length + ' dependents were left alone since they changed.'
      return {text, jobs: getHoverLines(uniq(map(changed, 'job_id')))}
    },

    // true while another read may show something new
    unfinished() {
      if (this.batch === null)
        return true
      return this.batch !== undefined
        && (this.batch.creating || this.batch.runs.some(run => !isComplete(run.state)))
    },

    // the server refuses to cancel a batch it's still creating
    cancellable() {
      return !this.batch.creating
        && this.batch.runs.some(run => run.state === 'scheduled' || run.state === 'waiting')
    },

    // the last run of each instance, since a retry comes after its original
    lastRuns() {
      return new Map(this.batch.runs.map(run => [instanceKey(run), run]))
    },

    // true once every run has finished and some instance didn't succeed
    canRerunFailed() {
      return !this.unfinished && Array.from(this.lastRuns.values()).some(run => run.state !== 'success')
    },

    // true if the batch ran the instance of the panel's run and it didn't succeed
    startFailed() {
      const run = this.lastRuns.get(instanceKey(this.rerunRun))
      return run !== undefined && run.state !== 'success'
    },

    // tree rows, each under the first run in the batch that its run is pinned to
    rows() {
      const runIds = new Set(this.batch.runs.map(run => run.run_id))
      return this.batch.runs.map(run => {
        const parent = run.pinned.find(run_id => runIds.has(run_id))
        return {key: run.run_id, parent, job_id: run.job_id, run}
      })
    },
  },

  methods: {
    sortStates,

    closeModal() {
      this.confirming = false
    },

    initBatch() {
      this.stopReading()
      // replaced when the page moves to another batch, which drops the replies in flight
      this.page = {reads: 0}
      Object.assign(this.$data, this.$options.data())
      setTitle(this.batch_id, 'rerun batch')
      this.readBatch()
    },

    stopReading() {
      window.clearTimeout(this.timer)
      this.page = null
    },

    request,

    async readBatch() {
      const page = this.page
      window.clearTimeout(this.timer)
      // only the newest read counts, since a late reply to an older one may have older states
      const read = ++page.reads
      await this.request(api.getRerunBatchUrl(this.batch_id, page.as_of), {},
        ({ as_of, runs, ...header }) => {
          if (read !== page.reads)
            return
          page.as_of = as_of
          // a later reply has only the runs that changed, and new ones go last
          const known = this.batch ? this.batch.runs : []
          const batch = {...header, runs: values({...keyBy(known, 'run_id'), ...keyBy(runs, 'run_id')})}
          // most reads bring nothing new, and drawing hundreds of rows again is slow
          if (!isEqual(batch, this.batch))
            this.batch = Object.freeze(batch)
        },
        () => { this.batch = undefined })
      if (page === this.page && this.unfinished) {
        // another read may have set one meanwhile
        window.clearTimeout(this.timer)
        this.timer = window.setTimeout(this.readBatch, POLL_INTERVAL)
      }
    },

    async cancelBatch() {
      this.closeModal()
      const page = this.page
      this.cancelling = true
      await this.request(api.getRerunBatchCancelUrl(this.batch_id), {method: 'POST'}, ({ run_ids }) => {
        this.skipped = run_ids.length
        this.readBatch()
      })
      if (page === this.page)
        this.cancelling = false
    },

    /**
     * Opens the rerun panel on the instance of the run the batch was started from.
     *
     * @returns {void}
     */
    openRerunPanel() {
      const page = this.page
      if (page.readingRun || this.rerunRun)
        return
      // needs no read, so it works once the start run is archived
      const own = this.lastRuns.get(instanceKey(this.batch))
      if (own) {
        this.rerunRun = Object.freeze(own)
        return
      }
      page.readingRun = true
      const { run_id } = this.batch
      this.request(api.getRunUrl(run_id), {}, ({ runs }) => {
        const start = runs[run_id]
        // the tree of the batch's own run takes in the runs of the batch
        this.rerunRun = Object.freeze(this.lastRuns.get(instanceKey(start)) || start)
      }).then(() => { page.readingRun = false })
    },
  },

  created() {
    // the page reads nothing from the summary, so it takes the smallest scope there is
    setSummaryScope({types: ['agent_conn']})
    this.initBatch()
  },

  beforeDestroy() {
    this.stopReading()
  },

  watch: {
    batch_id() {
      this.initBatch()
    },
  },
}
</script>

<style lang="scss" scoped>
.title {
  margin-bottom: 0.5rem;
}

.subhead {
  margin-bottom: 1rem;
  font-size: 130%;
}

.counts {
  flex-wrap: wrap;
  gap: 8px 3ch;
  margin-bottom: 1rem;
}

// looks like the run page's operation buttons
.cancel, .rerun-failed {
  padding: 6px 8px;
  border-color: #aaa;
  font-size: 85%;
  text-transform: uppercase;
}

.creating, .interrupted, .skipped, .left-alone {
  margin-bottom: 1rem;
}

.interrupted {
  color: #802;
}

// holds the hover of the job names
.left-alone {
  position: relative;
}

.run-row {
  gap: 2ch;

  .job {
    flex: 1;
    min-width: 0;
  }

  .state {
    width: 14ch;
  }
}

// on a narrow screen the job goes on its own line under the run and its state
@media (max-width: 600px) {
  .run-row {
    flex-wrap: wrap;
    row-gap: 0;

    .job {
      flex-basis: 100%;
      order: 1;
    }

    .state {
      width: auto;
    }
  }
}
</style>
