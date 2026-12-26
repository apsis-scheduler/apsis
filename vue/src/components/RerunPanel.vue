<template lang="pug">
//- the grey lines of a row or of the run, naming the jobs behind a count on hover
mixin notes(list)
  div.reason(v-for=("note in " + list) :key="note.text")
    span.tooltip.job-names(
      v-if="note.jobs.length > 0"
      tabindex="0"
      role="img"
      :aria-label="note.text + ', ' + note.jobs.join(', ')"
    )
      div.muted {{ note.text }}
      span.tooltiptext
        div(v-for="job_id in note.jobs" :key="job_id") {{ job_id }}
    div.muted(v-else) {{ note.text }}

div.rerun-panel(role="dialog" aria-labelledby="rerun-panel-title" tabindex="-1")
  div.header
    div.row-centered
      h2#rerun-panel-title Rerun {{ run.run_id }}
      button.close.icon-button(aria-label="Close" :disabled="sending" @click="close")
        CloseIcon
    div.run.row-centered.wrap-job
      JobWithArgs(:job-id="run.job_id" :args="run.args")
      State(:state="run.state" name)

  div.body
    label.check.row-centered
      input.root(type="checkbox" v-model="rerunRoot" :disabled="rootLocked")
      | Rerun this run
    div.root-notes
      +notes("rootNotes")
    div.warning(v-if="tree && tree.root.rerun === 'never'")
      | This job is marked never to be rerun in bulk. Rerunning this one run is still allowed.
    div.warning.in-batch(v-if="batchNote")
      BatchMessage(:message="batchNote")
    fieldset.this-run(v-if="offered.env || offered.command" :disabled="!rerunRoot")
      template(v-if="offered.env")
        div.field-name
          label(for="rerun-env") Env
          //- outside the label, so that a click on it doesn't focus the field
          span.tooltip.info(tabindex="0" role="img" :aria-label="envInfo")
            | ⓘ
            span.tooltiptext {{ envInfo }}
        input#rerun-env.env(type="text" v-model="edits.env" spellcheck="false")
      template(v-if="offered.command")
        div.field-name
          label(for="rerun-command") Command
          span.tooltip.info(tabindex="0" role="img" :aria-label="COMMAND_INFO")
            | ⓘ
            span.tooltiptext {{ COMMAND_INFO }}
        textarea#rerun-command.command(v-model="edits.command" rows="3" spellcheck="false")

    div.muted.status(v-if="tree === null") Reading dependents...
    div.error-message(v-else-if="tree === undefined")
      | Couldn't read the dependents{{ held ? '.' : ', so only this run can be rerun.' }}
    template(v-else-if="tree.instances.length > 0")
      div.downstream
        label.check.row-centered
          input(type="checkbox" v-model="downstream" :disabled="sending")
          | Rerun dependents

      template(v-if="downstream")
        fieldset(aria-label="Dependents to rerun")
          div.choice.row-centered(v-for="option in CHOICES" :key="option.value")
            label.check.row-centered
              input(type="radio" name="rerun-choice" :value="option.value" v-model="choice" :disabled="sending")
              span.name {{ option.name }}
            //- outside the label, so that a click on it doesn't pick the choice
            span.tooltip.info(tabindex="0" role="img" :aria-label="option.info")
              | ⓘ
              span.tooltiptext {{ option.info }}
            span {{ tree.counts[option.value] }} {{ tree.counts[option.value] === 1 ? 'run' : 'runs' }}
          div.warning.succeeded(v-if="succeededCount > 0")
            | {{ succeededCount }} succeeded {{ succeededCount === 1 ? 'run is of a job' : 'runs are of jobs' }}
            |  not marked rerun: always.

        div.waits(v-if="waitSummary")
          button.warning.icon-button.row-centered(
            :aria-expanded="String(waitsOpen)"
            @click="waitsOpen = !waitsOpen"
          )
            TriangleIcon(:direction="waitsOpen ? 'down' : 'right'")
            | {{ waitSummary.text }}
          div.waits-jobs(v-if="waitsOpen")
            div.wrap-job(v-for="{job_id, count} in waitSummary.jobs" :key="job_id")
              Job(:job-id="job_id")
              span.muted {{ count }} {{ count === 1 ? 'run' : 'runs' }}

        RunTree(:rows="rows")
          template(slot="row" slot-scope="{ row, open }")
            div.tree-row.row-centered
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
                  +notes("rowNotes[row.key]")
                div(v-else)
                  Job(:job-id="row.job_id")
                  span.times x{{ row.members.length }}
                  +notes("rowNotes[row.key]")
              Run(v-if="row.members.length === 1" :run-id="row.members[0].run_id")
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
    div.error-message(v-if="error" role="alert")
      BatchMessage(:message="error")
    div.actions.row-centered
      span.summary {{ summary }}
      button.cancel(:disabled="sending" @click="close") Cancel
      button.submit(:disabled="total === 0 || sending || held" @click="send") {{ sending ? 'Starting...' : 'Rerun ' + total }}

</template>

<script>
import { compact, fromPairs, isEmpty, keyBy, mapValues, pickBy, trimEnd } from 'lodash'

import * as api from '@/api'
import BatchMessage from '@/components/BatchMessage'
import CloseIcon from '@/components/icons/CloseIcon'
import TriangleIcon from '@/components/icons/TriangleIcon'
import Job from '@/components/Job'
import JobWithArgs from '@/components/JobWithArgs'
import Run from '@/components/Run'
import RunTree from '@/components/RunTree'
import State from '@/components/State'
import {
  clickCheckbox, getBlocked, getCheckbox, getDependentKeys, getInclude, getReasons, getRowReasons,
  getTicked, getTickedBelow, getTreeRows, getWaitNote, getWaitSummary, instanceKey, instanceName,
} from '@/downstream'
import { showNewRun } from '@/page'
import store from '@/store'

const CHOICES = [
  {
    value: 'not-succeeded',
    name: 'Failed',
    info: 'Reruns the dependents that failed, errored or were skipped.',
  },
  {
    value: 'everything',
    name: 'Everything',
    info: 'Reruns every dependent, including ones that succeeded. Jobs set to rerun: never are left out.',
  },
]

const COMMAND_INFO =
  'Runs this command for this one rerun. Its dependents and later runs keep the job\'s command.'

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
    // whether rerun this run starts ticked, if it can be unticked
    tickRoot: {type: Boolean, default: true},
  },

  components: {
    BatchMessage,
    CloseIcon,
    Job,
    JobWithArgs,
    Run,
    RunTree,
    State,
    TriangleIcon,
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
      COMMAND_INFO,
      // null until read, undefined if the read failed
      tree: null,
      // the user's tick on rerun this run, which counts while the box is unlocked
      rootTicked: this.tickRoot,
      downstream: this.rerunFailed,
      choice: CHOICES[0].value,
      // keys of the instances the user unticked
      unticked: [],
      // whether the jobs waited on outside the rerun are listed
      waitsOpen: false,
      // what the user may change for this run, empty until read
      offered: {},
      // the text of each offered field as edited
      edits: {},
      sending: false,
      error: null,
    }
  },

  computed: {
    // rerun this run can only be left out if the run's instance has succeeded
    rootLocked() {
      return !this.tree || this.tree.root.state !== 'success'
    },

    rerunRoot: {
      get() {
        return this.rootLocked || this.rootTicked
      },
      set(ticked) {
        this.rootTicked = ticked
      },
    },

    envInfo() {
      return 'Runs this run from another env. Its dependents keep their own. ' +
        `The name must match ${this.offered.env.pattern}.`
    },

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

    rowNotes() {
      const reasons = getReasons(this.instances, this.choice, this.unticked, this.blocked)
      const waits = mapValues(keyBy(this.instances, instanceKey), getWaitNote)
      const byKind = [reasons, waits].map(notes => getRowReasons(this.rows, notes))
      return fromPairs(this.rows.map(({key}) => [key, compact(byKind.map(notes => notes[key]))]))
    },

    rootNotes() {
      return compact([this.tree && getWaitNote(this.tree.root)])
    },

    // warns that the run's instance has an unfinished run in a rerun batch
    batchNote() {
      const batch_id = this.tree && this.tree.root.rerun_batch
      return batch_id && 'This job has an unfinished run in rerun batch ' + batch_id +
        '. Rerunning this run alone won\'t wait for that batch\'s upstream.'
    },

    waitSummary() {
      return getWaitSummary(this.rerunRoot ? this.tree.root : null, this.instances, this.ticked)
    },

    // ticked instances which succeeded and whose job isn't marked to rerun then
    succeededCount() {
      return this.instances.filter(i =>
        i.state === 'success' && i.rerun !== 'always' && this.ticked.has(instanceKey(i))
      ).length
    },

    // rerun failed sends nothing while the tree is being read, and a page which asked
    // for this run unticked sends nothing until the tree says if it can be
    held() {
      return (this.rerunFailed && this.tree === null) || (!this.tickRoot && !this.tree)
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
        parts.push(this.downstreamCount + (this.downstreamCount === 1 ? ' dependent' : ' dependents'))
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

    /**
     * Returns the reply of a read, or undefined if it fails.
     *
     * @param {URL} url
     * @returns {Promise<Object|undefined>}
     */
    async read(url) {
      try {
        const response = await fetch(url, {signal: this.abort.signal})
        return response.ok ? await response.json() : undefined
      }
      catch (err) {
        return undefined
      }
    },

    /**
     * Shows why a send failed, as a page error if the panel is gone.
     *
     * @param {string} message
     * @returns {void}
     */
    fail(message) {
      if (this.abort.signal.aborted)
        store.state.errors.push('rerun ' + this.run.run_id + ': ' + message)
      else
        this.error = message
    },

    async send() {
      // a second click can land before the button is disabled
      if (this.sending)
        return
      const options = {method: 'POST'}
      const body = {}
      // sent with nothing ticked too, so that the server checks the rerun
      if (this.downstream && this.instances.length > 0)
        Object.assign(body, {
          downstream: this.choice,
          include: getInclude(this.instances, this.ticked),
          rerun_root: this.rerunRoot,
        })
      if (!isEmpty(this.changes))
        body.changes = this.changes
      // with no dependents asked for and nothing changed this is a plain rerun, which has no body
      if (!isEmpty(body)) {
        options.headers = {'Content-Type': 'application/json'}
        options.body = JSON.stringify(body)
      }

      this.sending = true
      this.error = null
      try {
        const response = await fetch(api.getRerunUrl(this.run.run_id), options)
        const reply = response.ok ? await response.json() : await response.text()
        if (!response.ok) {
          // a proxy in front of the server may reply with no body
          this.fail(errorMessage(reply) || 'the server replied with status ' + response.status)
          return
        }
        if (this.abort.signal.aborted)
          return
        this.close()
        if (reply.rerun_batch)
          this.$router.push({ name: 'rerun-batch', params: { batch_id: reply.rerun_batch.id } })
        else
          showNewRun(this.$router, reply)
      }
      catch (err) {
        this.fail(String(err))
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
      this.error = null
    },

    // a refusal of the last send no longer applies
    downstream() {
      this.error = null
    },
  },

  created() {
    // what gets focus back on close
    this.opener = document.activeElement
    this.abort = new AbortController()
    const { run_id } = this.run
    this.read(api.getDownstreamUrl(run_id)).then(tree => { this.tree = Object.freeze(tree) })
    // the block just stays out if this fails
    this.read(api.getRerunChangesUrl(run_id)).then((offered = {}) => {
      this.offered = offered
      this.edits = mapValues(offered, 'current')
    })
  },

  mounted() {
    window.addEventListener('keydown', this.onKeydown)
    this.$el.focus()
  },

  beforeDestroy() {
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
  // wider than 720px only while it leaves a strip of the page in view
  width: clamp(720px, 100vw - 80px, 880px);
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
  gap: 1ch;
  min-height: 28px;
}

.warning {
  color: #802;
}

// lines up with the text of rerun this run, past its checkbox
.root-notes, .body > .warning {
  position: relative;
  padding-left: calc(20px + 1ch);
}

.status, .downstream {
  margin-top: 12px;
}

.waits {
  margin-bottom: 8px;

  button {
    gap: 1ch;
    // a button doesn't take the size of the text around it
    font-size: inherit;
    text-align: left;
  }

  svg {
    flex: none;
  }
}

// a long list scrolls here, so that the tree stays near
.waits-jobs {
  max-height: 30vh;
  overflow: auto;
  // lines up with the text of the line above, past its arrow
  padding-left: calc(1rem + 1ch);

  .muted {
    margin-left: 2ch;
  }
}

fieldset {
  border: none;
  min-width: 0;
  margin: 0 0 12px 0;
  padding: 0 0 0 3ch;

  .name {
    width: 11ch;
  }
}

.choice {
  gap: 1ch;

  .info {
    margin-right: 3ch;
  }

  // keeps the hidden hover from scrolling the panel sideways
  .tooltiptext {
    width: 18ch;
  }
}

.info:focus .tooltiptext {
  visibility: visible;
}

// else it wraps at every word, and wider would not fit a narrow screen
.tooltiptext {
  width: 24ch;
  overflow-wrap: anywhere;
}

.this-run {
  display: grid;
  grid-template-columns: max-content minmax(0, 1fr);
  align-items: start;
  gap: 4px 1ch;
  margin-top: 4px;
  // lines up with the text of rerun this run, past its checkbox
  padding-left: calc(20px + 1ch);

  // as tall as an input, so that it sits level with the first line of its field
  .field-name {
    display: flex;
    justify-content: flex-end;
    align-items: center;
    gap: 1ch;
    height: 28px;
  }

  input, textarea {
    box-sizing: border-box;
    width: 100%;
    min-width: 0;
    min-height: 28px;
    font-family: $base-code-font-family;
    font-size: 90%;
  }

  input:disabled, textarea:disabled {
    color: $global-light-color;
  }

  textarea {
    color: $global-color;
    resize: vertical;
    border-color: $global-frame-color;
    // puts the first line and its start where an input has them
    padding: 3px 10px;
    line-height: 20px;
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

.tree-row {
  position: relative;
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

// on a narrow screen the state and the run link go under the job
@media (max-width: 600px) {
  .tree-row {
    flex-wrap: wrap;
    // indents each wrapped line past the box, so that it starts under the job
    padding-left: calc(20px + 1ch);
    // keeps the box on the first line, level with the tree's arrow
    align-items: flex-start;

    input {
      margin-left: calc(-16px - 1ch);
    }

    // leaves room for the box only, so that the rest wraps
    .instance {
      flex-basis: calc(100% - 5ch);
    }

    .state {
      order: 1;
      width: auto;
    }

    .run-link {
      order: 2;
    }
  }
}

.footer {
  padding: 12px 24px;
  border-top: 1px solid $global-frame-color;

  // a long reply scrolls here, so that the buttons stay in view
  .error-message {
    max-height: 30vh;
    overflow: auto;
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
