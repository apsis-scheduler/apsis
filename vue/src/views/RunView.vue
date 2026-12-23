<template lang="pug">
div
  div.runs(v-if="run")
    div.title
      | Run {{ run_id }}
    div.subhead
      JobWithArgs(:job-id="run.job_id" :args="run.args")
      span(v-if="run && run.meta && run.meta.job && run.meta.job.labels")
        JobLabel.label(v-for="label in run.meta.job.labels" :key="label" :label="label")

    div.buttons.row-centered
      State.state(ref="state" :state="run.state" name)
      template(v-for="operation in OPERATIONS[run.state]")
        button.rerun(
          v-if="operation === 'rerun'"
          :key="operation"
          aria-haspopup="dialog"
          @click="rerunOpen = true"
        ) {{ operation }}
        OperationButton(
          v-else-if="operation !== 'stop' || (run.times && run.times.stop !== undefined && run.times.stop !== null)"
          :key="operation"
          :run_id="run_id"
          :operation="operation"
          :button="true"
        )

    div.notice.row-centered(v-if="rerunBatch" role="status")
      span
        | Started rerun batch&nbsp;
        router-link.run-link(
          :to="{ name: 'rerun-batch', params: { batch_id: rerunBatch.id } }"
        ) {{ rerunBatch.id }}
        | &nbsp;with {{ rerunBatch.run_ids.length }} {{ rerunBatch.run_ids.length === 1 ? 'run' : 'runs' }}.
        span(v-if="rerunBatch.changed.length === 1") &nbsp;1 instance was left alone since it changed.
        span(v-if="rerunBatch.changed.length > 1")
          | &nbsp;{{ rerunBatch.changed.length }} instances were left alone since they changed.
      button.dismiss(aria-label="Dismiss" @click="rerunBatch = null")
        CloseIcon

    Frame(
      title="Run History"
      :closed="isCollapsed.runs"
    )
      RunsList(
        :show-job="false"
        :max-completed-runs="12"
        :max-scheduled-runs="12"
        arg-column-style="separate"
        :highlight-run-id="run.run_id"
        :job-controls="false"
        :run-controls="false"
        :time-controls="true"
        :query="{show: 20, grouping: false, job_id: run.job_id, args: run.args || {}}"
        style="max-height: 60rem; overflow-y: auto;"
      )

    Frame(title="Details")
      div
        table.fields
          tbody
            tr(v-if="run.message")
              th message
              td {{ run.message }}

            tr(v-if="retry")
              th attempt
              td {{ retryAttempt(retry, run.state) }}

            tr(v-if="retry && retry.original")
              th original run
              td: Run(:run-id="retry.original")

            tr(v-if="retry && retry.next")
              th next run
              td: Run(:run-id="retry.next")

            tr(v-if="rerunBatchId")
              th rerun batch
              td: router-link.run-link(
                :to="{ name: 'rerun-batch', params: { batch_id: rerunBatchId } }"
              ) {{ rerunBatchId }}

            tr(v-if="rerunChanges")
              th rerun changes
              td
                div(v-if="rerunChanges.env")
                  | env from&nbsp;
                  span.code {{ rerunChanges.env.from }}
                  | &nbsp;to&nbsp;
                  span.code {{ rerunChanges.env.to }}
                template(v-if="rerunChanges.command")
                  div command from
                  div.code {{ rerunChanges.command.from }}
                  div to
                  div.code {{ rerunChanges.command.to }}
                div by {{ rerunChanges.user }}

            tr(v-if="run.program")
              th program
              td.no-padding: Program(:program="run.program")

            tr
              th conditions
              td.no-padding: table.fields: tbody
                tr(v-for="cond in run.conds" :key="cond.str")
                  td(style="padding-left: 0") {{ cond.str }}

            tr
              th elapsed
              td
                RunElapsed(:run="run")

            tr(v-if="run.times.stop")
              th scheduled stop
              td: Timestamp(:time="run.times.stop")

    Frame(title="Run Log")
      div
        table.fields.run-log
          tbody
            tr(v-for="rec of logLines" :key="rec.timestamp + rec.message")
              th: Timestamp(:time="rec.timestamp")
              td
                | {{ rec.before }}
                template(v-if="rec.batchId")
                  router-link.run-link(
                    :to="{ name: 'rerun-batch', params: { batch_id: rec.batchId } }"
                  ) {{ rec.batchId }}
                  | {{ rec.after }}

    Frame(title="Dependencies")
      RunDependencies(:run="run")

    Frame(title="Metadata" closed)
      div.objects
        template(v-if="meta && meta.state_reason")
          div.key state_reason
          div.value {{ meta.state_reason }}
        template(v-for="(value, key) in meta && meta.program || {}")
          div.key {{ key }}
          div.objects(v-if="typeof value === 'object' && !Array.isArray(value)")
            template(v-for="(v, k) in value")
              div.key {{ k }}
              div.value {{ v === null ? 'null' : v }}
          div.value(v-else) {{ value === null ? 'null' : value }}

    Frame(title="Output" v-if="hasOutput")
      div.output(v-if="outputMetadata")
        div.head
          span.name {{ outputMetadata.name }}
          span {{ outputMetadata.length }} bytes
          button.scroll(v-on:click="scrollTo('top')" :disabled="outputData === null")
            DoubleChevronIcon(:direction="'up'")
          button.scroll(v-on:click="scrollTo('end')" :disabled="outputData === null")
            DoubleChevronIcon(:direction="'down'")
        div.data(v-if="outputData !== null" ref="outputData")
          pre.pad {{ outputData }}
          div#anchor  <!-- to pin bottom scrolling -->

  div.error-message(v-else-if="run === undefined")
    div.title
      | {{ run_id }}

    | This run does not currently exist.
    | This may be a run that was previously scheduled but never run.

  RerunPanel(
    v-if="rerunOpen && run"
    :run="run"
    @sent="rerunBatch = $event"
    @close="rerunOpen = false"
  )

</template>

<script>
import { join } from 'lodash'

import * as api from '@/api'
import Frame from '@/components/Frame'
import CloseIcon from '@/components/icons/CloseIcon'
import DoubleChevronIcon from '@/components/icons/DoubleChevronIcon'
import Job from '@/components/Job'
import JobLabel from '@/components/JobLabel'
import JobWithArgs from '@/components/JobWithArgs'
import OperationButton from '@/components/OperationButton'
import { setFavicon, setTitle } from '@/page'
import Program from '@/components/Program'
import RerunPanel from '@/components/RerunPanel'
import Run from '@/components/Run'
import { applyRunSummary, isComplete, OPERATIONS, retryAttempt } from '@/runs'
import RunArgs from '@/components/RunArgs'
import RunDependencies from '@/components/RunDependencies'
import RunElapsed from '@/components/RunElapsed'
import RunsList from '@/components/RunsList'
import State from '@/components/State'
import Timestamp from '@/components/Timestamp'
import store from '@/store'
import { runScope, setSummaryScope } from '@/summary.js'
import { Socket, parseHttp } from '@/websocket.js'

export default {
  props: ['run_id'],
  components: {
    CloseIcon,
    OperationButton,
    Frame,
    Job,
    JobLabel,
    JobWithArgs,
    Program,
    RerunPanel,
    Run,
    RunArgs,
    RunDependencies,
    RunElapsed,
    RunsList,
    State,
    Timestamp,
    DoubleChevronIcon,
  },

  data() {
    return {
      isCollapsed: {
        runs: this.$route.query.runs !== null,
      },
      OPERATIONS,
      run: null,
      runSummary: null,
      runLog: null,
      outputMetadata: null,
      outputData: null,
      outputDataRequested: false,
      // Run metadata.
      meta: null,
      rerunOpen: false,
      // the rerun batch last started from this page
      rerunBatch: null,
      store,
      runUpdateSocket: null,
      outputDataUpdateSocket: null,
    }
  },

  computed: {
    runState() {
      return this.run ? this.run.state : null
    },

    title() {
      return [this.run_id, this.run && this.run.job_id]
    },

    hasOutput() {
      const state = this.runState
      return state === 'running' || state === 'stopping' || isComplete(state)
    },

    metadata() {
      return this.metadata ? this.metadata.program || {} : {}
    },

    retry() {
      // the updates socket carries newer metadata than the fetched run
      const meta = this.meta || (this.run && this.run.meta)
      return meta ? meta.retry : undefined
    },

    rerunBatchId() {
      const batch = this.run && this.run.meta && this.run.meta.rerun_batch
      return batch ? batch.id : undefined
    },

    rerunChanges() {
      return this.run && this.run.meta && this.run.meta.rerun_changes
    },

    // the run log, each message split around the batch id after "rerun batch"
    logLines() {
      return (this.runLog || []).map(rec => {
        const match = rec.message.match(/^([^]*?\brerun batch )(b[1-9][0-9]*)\b([^]*)$/)
        const [before, batchId, after] = match ? match.slice(1) : [rec.message]
        return {...rec, before, batchId, after}
      })
    },
  },

  methods: {
    join,
    retryAttempt,

    fetchRun() {
      const run_id = this.run_id
      const url = api.getRunUrl(run_id)
      fetch(url)
        .then(async (response) => {
          const run = response.ok ? (await response.json()).runs[run_id] : null
          // drop the response if the view moved on to another run
          if (run_id !== this.run_id)
            return
          if (response.ok)
            this.run = this.runSummary === null ? Object.freeze(run) : applyRunSummary(run, this.runSummary)
          else if (response.status === 404)
            this.run = undefined
          else
            store.state.errors.push('fetch ' + url + ' ' + response.status + ' ' + await response.text())
        })
    },

    getRunUpdates() {
      if (this.runUpdateSocket) {
        this.runUpdateSocket.close()
        this.runUpdateSocket = null
      }

      // Connect to live run updates.
      const url = api.getRunUpdatesUrl(this.run_id, true)
      this.runUpdateSocket = new Socket(
        url,
        msg => {
          msg = JSON.parse(msg.data)
          console.log('run msg:', Object.keys(msg).join(' '))
          if (msg.run) {
            this.runSummary = msg.run
            if (this.run)
              this.run = applyRunSummary(this.run, msg.run)
          }
          if (msg.meta)
            this.meta = msg.meta
          if (msg.run_log)
            this.runLog = msg.run_log
          if (msg.run_log_append)
            this.runLog.push(msg.run_log_append)
          if (msg.outputs && msg.outputs['output'])
            this.outputMetadata = msg.outputs['output']
        },
        () => {},
        err => { console.log(err) },
        () => {},
        { },
      )
      this.runUpdateSocket.open()
    },

    /**
     * Fetches output data from the HTTP endpoint.
     */
    getOutputData() {
      const url = api.getOutputDataUrl(this.run.run_id, 'output')

      // Don't request output more than once.
      if (this.outputDataRequested)
        return
      this.outputDataRequested = true

      fetch(url)
        // FIXME: Might not be text!
        // FIXME: Don't murder the browser with huge output or long lines.
        .then(async rsp => {
          this.outputData = await rsp.text()
        })
        // FIXME: Handle error.
        .catch(err => { console.log(err) })
    },

    stopOutputDataUpdates() {
      if (this.outputDataUpdateSocket) {
        this.outputDataUpdateSocket.close()
        this.outputDataUpdateSocket = null
      }
    },

    startOutputDataUpdates() {
      this.stopOutputDataUpdates()

      const url = api.getOutputDataUpdatesUrl(this.run_id, 'output', 0)
      this.outputDataUpdateSocket = new Socket(
        url,
        msg => {
          const decoder = new TextDecoder()
          msg.data.arrayBuffer().then(b => {
            let [headers, body] = parseHttp(b)
            let [ , start, , ] = headers['content-range'].match(/bytes=(\d+)-(\d+)\/(\d+)/)
            start = parseInt(start)
            body = decoder.decode(body)
            if (this.outputData === null)
              this.outputData = body
            else {
              if (start !== this.outputData.length)
                console.error('output data fragmentation:', this.outputData.length, start)
              this.outputData += body
            }
          })
        },
        () => {},
        err => { console.log(err) },
        () => {},
        { },
      )
      this.outputDataUpdateSocket.open()
    },

    initRun() {
      // The run may not yet be in the store, if the site was just loaded.
      // Don't treat this as a missing run (this.run === undefined) until the
      // single run API can't find it.
      this.run = store.state.runs.get(this.run_id) || null
      this.runSummary = null
      this.meta = null

      this.outputMetadata = null
      this.outputData = null
      this.outputDataRequested = false

      this.fetchRun()
      this.getRunUpdates()
    },

    scrollTo(where) {
      const el = this.$refs.outputData
      el.scrollTo(0, where === 'top' ? 0 : el.scrollHeight)
    },
  },

  beforeMount() {
    this.initRun()
  },

  beforeDestroy() {
    // Disconnect live run updates.
    this.runUpdateSocket.close()
    this.runUpdateSocket = null

    this.stopOutputDataUpdates()
    setFavicon(null)
  },

  watch: {
    // Reset state on nav from one run to another.
    '$route'(to, from) {
      this.initRun()
    },

    run_id() {
      this.rerunOpen = false
      this.rerunBatch = null
    },

    title: {
      immediate: true,
      handler(title) {
        setTitle(...title)
      },
    },

    run(run) {
      if (run)
        setSummaryScope(runScope(run))
    },

    runState(to, from) {
      // use the rendered state icon as the favicon
      this.$nextTick(() => {
        const state = this.$refs.state
        setFavicon(state ? state.$el.querySelector('svg') : null)
      })

      if (to === 'running')
        // Connect for live output data.
        this.startOutputDataUpdates()
      else
        this.stopOutputDataUpdates()

      if (isComplete(to) && (this.outputData === null || this.outputData.length < this.outputMetadata.length))
        // Fetch output data.
        this.getOutputData('output')
    },
  },

}
</script>

<style lang="scss" scoped>
@import '@/styles/index.scss';

.title {
  margin-bottom: 0.5rem;
}

.subhead {
  margin-bottom: 1rem;
  font-size: 130%;

  .label {
    font-size: 80%;
  }
}

.buttons {
  margin-bottom: 1.5rem;
}

// looks like the other operation buttons
.rerun {
  margin: 0 3px;
  font-size: 85%;
  text-transform: uppercase;
}

.notice {
  gap: 2ch;
  margin-bottom: 1.5rem;

  .dismiss {
    padding: 2px;
    border-color: transparent;
    background: none;
  }
}

.output {
  .head {
    padding-top: 0.5em;
    padding-bottom: 1em;

    span {
      display: inline-block;
      padding-right: 0.5em;
      &.name {
        font-weight: bold;
      }
    }

    button {
      margin: 0 0.2em;
      padding: 0 0.2em;
      background: none;
      border: 1px solid transparent;

      &:hover {
        border: 1px solid $global-button-color;
      }
    }
  }

  .data {
    max-height: 50vh;
    margin-bottom: 0.5em;

    overflow-y: scroll;
    * {
      overflow-anchor: none;
    }

    pre {
      padding: 0;
      font-family: "Roboto mono", monospaced;
    }

    #anchor {
      overflow-anchor: auto;
      height: 1px;
    }
  }
}

.state {
  font-weight: bold;
  margin-right: 2ex;
}

.subfields {
  font-size: 85%;

  th {
    font-size: 85%;
    min-width: 24ex;
  }

  th, td {
    line-height: 1.1rem;
    padding-top: 0;
    padding-bottom: 0;
  }
}

.run-log {
  margin-top: 0.75rem;
  margin-bottom: 0.75rem;
  th, td {
    line-height: 1.5rem;
    padding-top: 0 !important;
    padding-bottom: 0 !important;
  }
}

.objects {
  display: grid;
  grid-template-columns: minmax(12em, max-content) max-content;

  .key, .value {
    padding: 2px 0;
  }

  .key {
    font-size: 0.875rem;
    font-weight: normal;
    text-transform: uppercase;
    color: #999;
  }

  .value {
    font-family: $base-code-font-family;
    font-size: 90%;
  }
}
</style>

