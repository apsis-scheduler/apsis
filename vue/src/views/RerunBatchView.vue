<template lang="pug">
div
  div(v-if="batch")
    div.title
      | Rerun batch {{ batch_id }}
    div.subhead
      | {{ CHOICE_NAMES[batch.choice] }} of&nbsp;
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

    div.skipped(v-if="skipped !== null") Skipped {{ skipped }} {{ skipped === 1 ? 'run' : 'runs' }}.
    div.left-alone(v-if="leftAlone > 0")
      | {{ leftAlone }} {{ leftAlone === 1 ? 'instance was' : 'instances were' }}
      | left alone since {{ leftAlone === 1 ? 'it' : 'they' }} changed.

    Frame(title="Runs")
      RunTree(:rows="rows")
        template(slot="row" slot-scope="{ row }")
          div.run-row.row-centered
            Run(:run-id="row.key")
            div.job.wrap-job
              JobWithArgs(:job-id="row.job_id" :args="row.run.args")
              span.also.muted(v-if="row.others.length > 0") also waits on {{ row.others.join(', ') }}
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
    @sent="showBatch"
    @close="rerunRun = null"
  )

</template>

<script>
import { isEqual, without } from 'lodash'

import * as api from '@/api'
import ConfirmationModal from '@/components/ConfirmationModal'
import Frame from '@/components/Frame'
import JobWithArgs from '@/components/JobWithArgs'
import RerunPanel from '@/components/RerunPanel'
import Run from '@/components/Run'
import RunTree from '@/components/RunTree'
import State from '@/components/State'
import Timestamp from '@/components/Timestamp'
import { instanceKey } from '@/downstream'
import { setTitle } from '@/page'
import { CHOICE_NAMES, isComplete, sortStates } from '@/runs'
import store from '@/store'
import { setSummaryScope } from '@/summary.js'

// ms from the end of one read of an unfinished batch to the next
const POLL_INTERVAL = 3000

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
    // number of instances the rerun which started this batch left alone, from the query
    leftAlone() {
      return Number(this.$route.query.changed)
    },

    // true while another read may show something new
    unfinished() {
      if (this.batch === null)
        return true
      return this.batch !== undefined && this.batch.runs.some(run => !isComplete(run.state))
    },

    cancellable() {
      return this.batch.runs.some(run => run.state === 'scheduled' || run.state === 'waiting')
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
        return {
          key: run.run_id,
          parent,
          job_id: run.job_id,
          run,
          others: parent ? without(run.pinned, parent) : [],
        }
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
      this.page = {}
      Object.assign(this.$data, this.$options.data())
      setTitle(this.batch_id, 'rerun batch')
      this.readBatch()
    },

    stopReading() {
      window.clearTimeout(this.timer)
      this.page = null
    },

    /**
     * Calls `use` with the JSON reply of a request, or shows the error, unless the page moved on.
     *
     * @param {URL} url
     * @param {Object} options - for `fetch`
     * @param {function(Object): void} use
     * @param {function(): void} [missing] - called on a 404 instead of showing the error
     * @returns {Promise<void>}
     */
    async request(url, options, use, missing) {
      const page = this.page
      try {
        const response = await fetch(url, options)
        const reply = await (response.ok ? response.json() : response.text())
        if (page !== this.page)
          return
        if (response.ok)
          use(reply)
        else if (response.status === 404 && missing)
          missing()
        else
          store.state.errors.push('fetch ' + url + ' ' + response.status + ' ' + reply)
      }
      catch (err) {
        if (page === this.page)
          store.state.errors.push('fetch ' + url + ' ' + err)
      }
    },

    async readBatch() {
      const page = this.page
      window.clearTimeout(this.timer)
      await this.request(api.getRerunBatchUrl(this.batch_id), {},
        batch => {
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

    /**
     * Goes to the page of a rerun batch.
     *
     * @param {{id: string, changed: Object[]}} batch
     * @returns {void}
     */
    showBatch({ id, changed }) {
      const query = changed.length > 0 ? { changed: changed.length } : {}
      this.$router.push({ name: 'rerun-batch', params: { batch_id: id }, query })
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

.skipped, .left-alone {
  margin-bottom: 1rem;
}

.run-row {
  gap: 2ch;

  .job {
    flex: 1;
    min-width: 0;
  }

  .also {
    margin-left: 2ch;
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
