<template lang="pug">
div.rerun-panel(role="dialog" aria-labelledby="rerun-panel-title" tabindex="-1")
  div.header
    div.row-centered
      h2#rerun-panel-title Rerun {{ run.run_id }}
      button.close(aria-label="Close" :disabled="sending" @click="close")
        CloseIcon
    div.run.row-centered.wrap-job
      JobWithArgs(:job-id="run.job_id" :args="run.args")
      State(:state="run.state" name)

  div.body
    label.check
      input.root(type="checkbox" v-model="rerunRoot")
      | Rerun this run
    div.warning(v-if="tree && tree.root.rerun === 'never'")
      | This job is marked never to be rerun in bulk. Rerunning this one run is still allowed.
    fieldset.this-run(v-if="offered.env || offered.command" :disabled="!rerunRoot")
      legend This run
      template(v-if="offered.env")
        label.field
          span Env
          input.env(type="text" v-model="edits.env" spellcheck="false")
        div.muted.hint must match {{ offered.env.pattern }}
      label.field(v-if="offered.command")
        span Command
        textarea.command(v-model="edits.command" rows="3" spellcheck="false")

    div.muted.status(v-if="tree === null") Reading downstream runs...
    div.error-message(v-else-if="tree === undefined")
      | Couldn't read the downstream runs, so only this run can be rerun.
    template(v-else-if="tree.instances.length > 0")
      div.downstream.row-centered
        label.check
          input(type="checkbox" v-model="downstream")
          | Rerun downstream
        span.muted {{ failedCount }} failed, errored or skipped downstream

      template(v-if="downstream")
        fieldset(aria-label="Downstream runs to rerun")
          label.check(v-for="option in CHOICES" :key="option.value")
            input(type="radio" name="rerun-choice" :value="option.value" v-model="choice")
            span.name {{ option.name }}
            span.muted.setting rerun: {{ option.value }}
            span {{ tree.counts[option.value] }} {{ tree.counts[option.value] === 1 ? 'run' : 'runs' }}

        div.truncated(v-if="tree.truncated")
          | The tree is cut short and shows {{ tree.instances.length }} instances.

        RunTree(:rows="rows")
          template(slot="row" slot-scope="{ row, open }")
            div.tree-row
              input(
                type="checkbox"
                v-tick="checkboxes[row.key]"
                :disabled="checkboxes[row.key].disabled"
                :aria-label="label(row)"
                @change="click(row)"
              )
              div.instance.wrap-job
                div(v-if="row.members.length === 1")
                  JobWithArgs(:job-id="row.job_id" :args="row.members[0].args")
                  div.muted.also(v-if="row.members[0].parents.length > 1")
                    | also depends on {{ otherParents(row.members[0]) }}
                  div.muted.reason(v-if="reasons[row.key]") {{ reasons[row.key] }}
                div(v-else)
                  Job(:job-id="row.job_id")
                  span.times x{{ row.members.length }}
                  div.muted.reason(v-if="reasons[row.key]") {{ reasons[row.key] }}
              div.state
                State(v-if="row.state" :state="row.state" name)
                div.muted.to-rerun(v-if="!open && tickedBelow[row.key]")
                  | {{ tickedBelow[row.key] }} to rerun

  div.changes(v-if="!isEmpty(changes)")
    div(v-for="(value, key) in changes" :key="key")
      | {{ key }} will change from
      div.code.value {{ offered[key].current }}
      | to
      div.code.value {{ value }}

  div.footer
    div.error-message(v-if="error" role="alert") {{ error }}
    div.actions.row-centered
      span.summary {{ summary }}
      button.cancel(:disabled="sending" @click="close") Cancel
      button.submit(:disabled="total === 0 || sending" @click="send") Rerun {{ total }}

</template>

<script>
import { isEmpty, mapValues, pickBy, trimEnd } from 'lodash'

import * as api from '@/api'
import CloseIcon from '@/components/icons/CloseIcon'
import Job from '@/components/Job'
import JobWithArgs from '@/components/JobWithArgs'
import RunTree from '@/components/RunTree'
import State from '@/components/State'
import {
  clickCheckbox, getBlocked, getCheckbox, getDependentKeys, getInclude, getReasons, getRowReasons,
  getTicked, getTickedBelow, getTreeRows, instanceName,
} from '@/downstream'
import { showNewRun } from '@/page'

const CHOICES = [
  {value: 'not-succeeded', name: 'Failed, errored or skipped'},
  {value: 'always', name: 'All'},
]

/**
 * Returns the message of an API error reply.
 *
 * @param {string} text - the reply body
 * @returns {string}
 */
function errorMessage(text) {
  try {
    return JSON.parse(text).error || text
  }
  catch (err) {
    return text
  }
}

export default {
  name: 'RerunPanel',
  props: {
    // the run to rerun
    run: {type: Object, required: true},
    // opens with rerun downstream ticked
    rerunFailed: Boolean,
    // whether rerun this run starts ticked
    tickRoot: {type: Boolean, default: true},
  },

  components: {
    CloseIcon,
    Job,
    JobWithArgs,
    RunTree,
    State,
  },

  directives: {
    /**
     * Sets a checkbox on every render, since a click changes it on its own.
     *
     * @param {HTMLInputElement} el
     * @param {{value: {checked: boolean, indeterminate: boolean}}} binding
     * @returns {void}
     */
    tick(el, { value }) {
      el.checked = value.checked
      el.indeterminate = value.indeterminate
    },
  },

  data() {
    return {
      CHOICES,
      // null until read, undefined if the read failed
      tree: null,
      rerunRoot: this.tickRoot,
      downstream: this.rerunFailed,
      choice: CHOICES[0].value,
      // keys of the instances the user unticked
      unticked: [],
      // what the user may change for this run, empty until read
      offered: {},
      // the text of each offered field as edited
      edits: {},
      sending: false,
      error: null,
    }
  },

  computed: {
    instances() {
      return this.tree ? this.tree.instances : []
    },

    rows() {
      return getTreeRows(this.instances)
    },

    dependents() {
      return getDependentKeys(this.instances)
    },

    blocked() {
      return getBlocked(this.dependents, this.unticked)
    },

    ticked() {
      return getTicked(this.instances, this.choice, this.unticked, this.blocked)
    },

    tickedBelow() {
      return getTickedBelow(this.rows, this.ticked)
    },

    checkboxes() {
      const checkboxes = {}
      for (const row of this.rows)
        checkboxes[row.key] = getCheckbox(
          row.members, this.choice, this.dependents, this.unticked, this.blocked, this.ticked)
      return checkboxes
    },

    reasons() {
      return getRowReasons(this.rows, getReasons(this.instances, this.choice, this.blocked))
    },

    failedCount() {
      return this.instances.filter(i => ['failure', 'error', 'skipped'].includes(i.state)).length
    },

    downstreamCount() {
      return this.downstream ? this.ticked.size : 0
    },

    total() {
      return this.downstreamCount + (this.rerunRoot ? 1 : 0)
    },

    // the edited fields that differ, which are what gets sent
    changes() {
      if (!this.rerunRoot)
        return {}
      // newlines at the end show no line, so they don't count
      return pickBy(this.edits, (value, key) =>
        trimEnd(value, '\n') !== trimEnd(this.offered[key].current, '\n'))
    },

    summary() {
      const parts = []
      if (this.rerunRoot)
        parts.push('this run')
      if (this.downstreamCount > 0)
        parts.push(this.downstreamCount + ' downstream')
      return parts.join(' + ') || 'nothing to rerun'
    },
  },

  methods: {
    isEmpty,

    /**
     * Returns the label of a row's checkbox.
     *
     * @param {{job_id: string, members: Object[]}} row
     * @returns {string}
     */
    label({job_id, members}) {
      return members.length === 1
        ? 'Rerun ' + instanceName(members[0])
        : 'Rerun ' + members.length + ' instances of ' + job_id
    },

    /**
     * Returns the names of the parents an instance isn't drawn under.
     *
     * @param {{parents: Object[]}} instance
     * @returns {string}
     */
    otherParents({parents}) {
      return parents.slice(1).map(instanceName).join(', ')
    },

    /**
     * Ticks or unticks the instances of a row.
     *
     * @param {{key: string}} row
     * @returns {void}
     */
    click({key}) {
      this.unticked = clickCheckbox(this.unticked, this.checkboxes[key])
    },

    close() {
      this.$emit('close')
      this.opener.focus()
    },

    /**
     * Closes on the escape key.
     *
     * @param {KeyboardEvent} event
     * @returns {void}
     */
    onKeydown(event) {
      // a tree's filter box clears itself on escape
      // and escape in a field of this run must not drop what was typed
      const inField = event.target.matches('.tree .controls input, .this-run input, .this-run textarea')
      if (event.key === 'Escape' && !inField && !this.sending)
        this.close()
    },

    readTree() {
      const url = api.getDownstreamUrl(this.run.run_id)
      fetch(url, {signal: this.abort.signal})
        .then(async (response) => {
          const tree = response.ok ? Object.freeze(await response.json()) : undefined
          if (!this.closed)
            this.tree = tree
        })
        .catch(() => {
          if (!this.closed)
            this.tree = undefined
        })
    },

    /**
     * Reads what the user may change for this run.
     *
     * @returns {void}
     */
    readChanges() {
      const url = api.getRerunChangesUrl(this.run.run_id)
      fetch(url, {signal: this.abort.signal})
        .then(async (response) => {
          const offered = response.ok ? await response.json() : {}
          if (this.closed)
            return
          this.offered = offered
          this.edits = mapValues(offered, 'current')
        })
        // the block just stays out
        .catch(() => {})
    },

    async send() {
      // a second click can land before the button is disabled
      if (this.sending)
        return
      const options = {method: 'POST'}
      const body = {}
      if (this.downstreamCount > 0)
        Object.assign(body, {
          downstream: this.choice,
          include: getInclude(this.instances, this.ticked),
          rerun_root: this.rerunRoot,
        })
      if (!isEmpty(this.changes))
        body.changes = this.changes
      // with nothing downstream or changed this is a plain rerun, which has no body
      if (!isEmpty(body)) {
        options.headers = {'Content-Type': 'application/json'}
        options.body = JSON.stringify(body)
      }

      this.sending = true
      this.error = null
      try {
        const response = await fetch(api.getRerunUrl(this.run.run_id), options)
        const reply = response.ok ? await response.json() : await response.text()
        if (this.closed)
          return
        if (!response.ok) {
          this.error = errorMessage(reply)
          return
        }
        if (reply.rerun_batch)
          this.$emit('sent', reply.rerun_batch)
        this.close()
        if (!reply.rerun_batch)
          showNewRun(this.$router, reply)
      }
      catch (err) {
        if (!this.closed)
          this.error = String(err)
      }
      finally {
        this.sending = false
      }
    },
  },

  watch: {
    // each choice starts from what the server says
    choice() {
      this.unticked = []
    },
  },

  created() {
    this.closed = false
    // what gets focus back on close
    this.opener = document.activeElement
    this.abort = new AbortController()
    this.readTree()
    this.readChanges()
  },

  mounted() {
    window.addEventListener('keydown', this.onKeydown)
    this.$el.focus()
  },

  beforeDestroy() {
    this.closed = true
    // only the read is aborted, since the server may be part way through a rerun
    this.abort.abort()
    window.removeEventListener('keydown', this.onKeydown)
  },
}
</script>

<style lang="scss" scoped>
@import '@/styles/vars.scss';

// no z-index, so that a confirm modal still covers the panel
.rerun-panel {
  position: fixed;
  top: 0;
  right: 0;
  bottom: 0;
  width: 720px;
  max-width: 100%;
  box-sizing: border-box;
  display: flex;
  flex-direction: column;
  background: $global-background;
  border-left: 1px solid $global-frame-color;
  box-shadow: -4px 0 16px rgba(0, 0, 0, 0.12);
  animation: slide-in 0.2s ease-out;

  &:focus {
    outline: none;
  }
}

@keyframes slide-in {
  from {
    transform: translateX(100%);
  }
}

.header {
  padding: 12px 24px;
  border-bottom: 1px solid $global-frame-color;
}

h2 {
  flex: 1;
  margin: 0;
  font-weight: normal;
}

.close {
  padding: 2px;
  border-color: transparent;
  background: none;
}

.run {
  flex-wrap: wrap;
  gap: 2ch;
  margin-top: 4px;
}

.body {
  flex: 1;
  overflow: auto;
  padding: 12px 24px;
}

.check {
  display: flex;
  align-items: center;
  gap: 1ch;
  min-height: 28px;
}

.warning {
  color: #802;
}

.status, .downstream {
  margin-top: 12px;
}

.downstream {
  justify-content: space-between;
}

fieldset {
  border: none;
  min-width: 0;
  margin: 0 0 12px 0;
  padding: 0 0 0 3ch;

  .name {
    width: 24ch;
  }

  .setting {
    flex: 1;
  }
}

.this-run {
  margin-top: 8px;

  .field {
    display: flex;
    align-items: flex-start;
    gap: 1ch;
    margin-top: 4px;

    span {
      width: 9ch;
      line-height: 28px;
    }
  }

  input, textarea {
    flex: 1;
    min-width: 0;
    min-height: 28px;
    font-family: $base-code-font-family;
    font-size: 90%;
  }

  input:disabled {
    color: $global-light-color;
  }

  textarea {
    resize: vertical;
    border-color: $global-frame-color;
  }

  .hint {
    padding-left: 10ch;
    overflow-wrap: anywhere;
  }
}

// long commands scroll here, so that the footer stays in view
.changes {
  max-height: 30vh;
  overflow: auto;
  padding: 8px 24px;
  border-top: 1px solid $global-frame-color;

  .value {
    min-height: 1.2em;
    padding-left: 2ch;
    white-space: pre-wrap;
    overflow-wrap: anywhere;
  }
}

.truncated {
  margin-bottom: 8px;
  color: #802;
}

.muted {
  font-size: 85%;
  color: $global-light-color;
}

.tree-row {
  display: flex;
  align-items: center;
  gap: 1ch;
  padding: 2px 0;

  .instance {
    flex: 1;
    min-width: 0;
  }

  .times {
    margin-left: 2ch;
  }

  .state {
    width: 12ch;
  }
}

// on a narrow screen the state goes under the job
@media (max-width: 600px) {
  .tree-row {
    flex-wrap: wrap;

    .state {
      box-sizing: border-box;
      width: 100%;
      padding-left: 3ch;
    }
  }
}

.footer {
  padding: 12px 24px;
  border-top: 1px solid $global-frame-color;

  .error-message {
    margin: 0 0 8px 0;
  }

  .summary {
    flex: 1;
  }

  button {
    height: 32px;
    margin-left: 8px;

    &:disabled {
      color: $global-light-color;
    }
  }
}
</style>
