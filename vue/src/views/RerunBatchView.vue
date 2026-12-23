<template lang="pug">
div
  div(v-if="batch")
    div.title
      | Rerun batch {{ batch_id }}
    div.subhead
      | rerun of&nbsp;
      Run(:run-id="batch.run_id")
      | &nbsp;with {{ CHOICE_NAMES[batch.choice] || batch.choice }}, started&nbsp;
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
    div.left-alone(v-if="leftAlone !== null")
      | {{ leftAlone }} {{ leftAlone === '1' ? 'instance was' : 'instances were' }}
      | left alone since {{ leftAlone === '1' ? 'it' : 'they' }} changed.

    Frame(title="Runs")
      RunTree(:rows="rows")
        template(slot="row" slot-scope="{ row }")
          div.run-row
            Run(:run-id="row.key")
            div.job.wrap-job
              JobWithArgs(:job-id="row.job_id" :args="row.run.args")
              span.also(v-if="row.others.length > 0") also waits on {{ row.others.join(', ') }}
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
import { without } from 'lodash'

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
import { isComplete, sortStates } from '@/runs'
import store from '@/store'

// ms from the end of one read of an unfinished batch to the next
const POLL_INTERVAL = 3000

const CHOICE_NAMES = {
  'not-succeeded': 'failed, errored or skipped',
  'always': 'all',
}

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
      const changed = String(this.$route.query.changed)
      return /^[1-9][0-9]*$/.test(changed) ? changed : null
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
      // state of reading this batch, replaced when the page moves to another
      this.poll = {timer: null, reading: false, again: false, readingRun: false}
      this.batch = null
      this.confirming = false
      this.cancelling = false
      this.skipped = null
      this.rerunRun = null
      setTitle(this.batch_id, 'rerun batch')
      this.readBatch()
    },

    stopReading() {
      if (this.poll)
        window.clearTimeout(this.poll.timer)
      this.poll = null
    },

    readBatch() {
      const poll = this.poll
      window.clearTimeout(poll.timer)
      if (poll.reading) {
        // the reply in flight may be older than a cancel, so read again after it
        poll.again = true
        return
      }
      poll.reading = true

      const url = api.getRerunBatchUrl(this.batch_id)
      fetch(url)
        .then(async (response) => {
          const reply = response.ok ? await response.json() : await response.text()
          // drop the reply if the page moved on or closed
          if (poll !== this.poll)
            return
          if (response.ok)
            this.batch = Object.freeze(reply)
          else if (response.status === 404)
            this.batch = undefined
          else
            store.state.errors.push('fetch ' + url + ' ' + response.status + ' ' + reply)
        })
        .catch(err => {
          if (poll === this.poll)
            store.state.errors.push('fetch ' + url + ' ' + err)
        })
        .then(() => {
          poll.reading = false
          if (poll !== this.poll)
            return
          if (poll.again) {
            poll.again = false
            this.readBatch()
          }
          else if (this.unfinished)
            poll.timer = window.setTimeout(() => this.readBatch(), POLL_INTERVAL)
        })
    },

    cancelBatch() {
      this.closeModal()
      const poll = this.poll
      const url = api.getRerunBatchCancelUrl(this.batch_id)
      this.cancelling = true
      fetch(url, {method: 'POST'})
        .then(async (response) => {
          if (!response.ok) {
            store.state.errors.push('fetch ' + url + ' ' + response.status + ' ' + await response.text())
            return
          }
          const { run_ids } = await response.json()
          if (poll !== this.poll)
            return
          this.skipped = run_ids.length
          this.readBatch()
        })
        .catch(err => { store.state.errors.push('fetch ' + url + ' ' + err) })
        .then(() => {
          if (poll === this.poll)
            this.cancelling = false
        })
    },

    /**
     * Opens the rerun panel on the instance of the run the batch was started from.
     *
     * @returns {void}
     */
    openRerunPanel() {
      const poll = this.poll
      if (poll.readingRun || this.rerunRun)
        return
      const run_id = this.batch.run_id
      const url = api.getRunUrl(run_id)
      poll.readingRun = true
      fetch(url)
        .then(async (response) => {
          const reply = response.ok ? await response.json() : await response.text()
          if (poll !== this.poll)
            return
          if (response.ok) {
            const start = reply.runs[run_id]
            // the tree of the batch's own run takes in the runs of the batch
            this.rerunRun = Object.freeze(this.lastRuns.get(instanceKey(start)) || start)
          }
          else
            store.state.errors.push('fetch ' + url + ' ' + response.status + ' ' + reply)
        })
        .catch(err => {
          if (poll === this.poll)
            store.state.errors.push('fetch ' + url + ' ' + err)
        })
        .then(() => { poll.readingRun = false })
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
@import '@/styles/vars.scss';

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
  display: flex;
  align-items: center;
  gap: 2ch;

  .job {
    flex: 1;
    min-width: 0;
  }

  .also {
    margin-left: 2ch;
    font-size: 85%;
    color: $global-light-color;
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
