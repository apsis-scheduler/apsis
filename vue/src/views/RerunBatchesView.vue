<template lang="pug">
div
  h1 Batches

  //- a field the runs page has too sits where that page has it
  div.controls
    div
      .label Started by:
      WordsInput(v-model="user")
      HelpButton
        p Syntax: <b>username</b>
        p Show only batches which this user started.

    div
      .label Keywords:
      WordsInput(v-model="keywords")
      HelpButton
        p Syntax: <b>keyword keyword&hellip;</b>
        p Show only batches with a run whose job ID contains each <b>keyword</b>.

    div
      .label Run:
      WordsInput(v-model="runId")
      HelpButton
        p Syntax: <b>run ID</b>
        p Show only batches which have this run or were started from it.

    div
      .label Run Args:
      WordsInput(v-model="args")
      HelpButton
        p Syntax: <b>arg=value arg=value&hellip;</b>
        p Show only batches started from a run which has all run args <b>arg</b> set to corresponding <b>value</b>.

    div
      .label States:
      StatesSelect(:key="queryKey" v-model="states")

    //- starts a row without a blank field before it, which would show on a narrow screen
    div(style="grid-column-start: 1")
      .label Show:
      DropList.counts(
        :key="queryKey"
        :value="COUNTS.indexOf(show)"
        @input="show = COUNTS[$event]"
      )
        div(v-for="count in COUNTS")
          div {{ count }} batches

    div
      .label Time:
      div(style="display: flex; height: 100%;")
        button(
          style="padding: 0 4px; border-top-right-radius: 0; border-bottom-right-radius: 0;"
          :disabled="!more || noStates"
          @click="earlier"
        )
          TriangleIcon(direction="left")
        TimeInput(:value="time" @input="setTime")
        button(
          style="padding: 0 4px; border-top-left-radius: 0; border-bottom-left-radius: 0;"
          :disabled="time === 'now' || noStates"
          @click="later"
        )
          TriangleIcon(direction="right")
      HelpButton
        p Show the batches started at or before this time, newest first.
        p <b>Now</b> follows the newest batches.
        p Specify another date and/or time. The arrows move backward or forward in time.

    div &nbsp;

    div
      .label Order:
      div
        | Time &#8681;
        Toggle.toggle(v-model="asc")
        | Time &#8679; &nbsp;
        HelpButton
          p Time batches chronologically upward or downward.
      div &nbsp;

    div
      .label Showing:
      div(style="display: grid; width: 100%; grid-template-columns: 1fr 1em 1fr;")
        span(style="justify-self: start") {{ showing[0] }}
        span &mdash;
        span(style="justify-self: end") {{ showing[1] }}
      div &nbsp;

  div(v-if="batches === null") Loading batches.
  div(v-else-if="batches.length === 0 && filters.length === 0 && time === 'now'") No rerun batches.
  div(v-else-if="rows.length === 0") No batches match.
  table.widetable(v-else)
    thead
      tr
        th Batch
        th Job
        th Started
        th By
        th States
    tbody
      tr(v-for="batch in rows" :key="batch.id")
        td: router-link.run-link(
          :to="{ name: 'rerun-batch', params: { batch_id: batch.id } }"
        ) {{ batch.id }}
        td: div.wrap-job
          Job(:job-id="batch.job_id")
          | {{ ' ' }}
          RunArgs(
            :args="batch.args"
            clickable
            :selected="selected"
            @click="toggle"
          )
        td: Timestamp(:time="batch.time")
        td: span.user(@click="user = [batch.user]") {{ batch.user }}
        td
          .counts.row-centered
            span.row-centered(v-for="state in sortStates(Object.keys(batch.counts))" :key="state")
              | {{ batch.counts[state] }}&nbsp;
              State(:state="state" name)

  button.older(v-if="more && !noStates" :disabled="loading" @click="showOlder")
    | {{ loading ? 'Loading...' : 'Show older' }}

</template>

<script>
import { intersection, isEqual, join, last, pickBy, toPairs, unionBy } from 'lodash'
import moment from 'moment-timezone'

import * as api from '@/api'
import DropList from '@/components/DropList'
import HelpButton from '@/components/HelpButton'
import Job from '@/components/Job'
import RunArgs from '@/components/RunArgs'
import State from '@/components/State'
import StatesSelect from '@/components/StatesSelect'
import TimeInput from '@/components/TimeInput'
import Timestamp from '@/components/Timestamp'
import Toggle from '@/components/Toggle'
import TriangleIcon from '@/components/icons/TriangleIcon'
import WordsInput from '@/components/WordsInput'
import { IDLE_POLL_INTERVAL, POLL_INTERVAL, request } from '@/page'
import {
  STATES, argsToArray, arrayToArgs, isComplete, joinWords, sortStates, splitWords, toggleArg,
} from '@/runs'
import store from '@/store.js'
import { setSummaryScope } from '@/summary.js'
import { formatTime, parseCompactUTCTime } from '@/time'

// page sizes to pick from, up to the most the server sends
const COUNTS = [20, 50, 100, 200]

// the runs page's url time with milliseconds, which an arrow's time may have
const URL_TIME = 'YYYYMMDD[T]HHmmss.SSS[Z]'

/**
 * Returns the number in a batch's ID, which orders batches from oldest to newest.
 *
 * @param {{id: string}} batch
 * @returns {number}
 */
function number({ id }) {
  return Number(id.slice(1))
}

/**
 * Returns true if a batch's row may still change.
 *
 * @param {{creating: boolean, counts: Object<string, number>}} batch
 * @returns {boolean}
 */
function isUnfinished({ creating, counts }) {
  return creating || Object.keys(counts).some(state => !isComplete(state))
}

/**
 * Reads the filters, time, order and page size from a URL query.
 *
 * @param {Object<string, string>} query
 * @returns {{keywords: string[] | null, args: string[] | null, states: string[] | null,
 *   user: string[] | null, runId: string[] | null, time: string, asc: boolean, show: number}}
 */
function urlToFilters({ keywords, args, states, user, run_id, time, asc, show }) {
  const known = intersection(splitWords(states), STATES)
  return {
    // the words of each box, null when empty
    keywords: splitWords(keywords),
    args: splitWords(args),
    user: splitWords(user),
    runId: splitWords(run_id),
    // the states picked, null for all
    states: known.length > 0 ? known : null,
    // only batches started at or before this are listed, or 'now' for the newest
    // the shared parser only checks the text here since it drops milliseconds
    time: time && parseCompactUTCTime(time) ? moment.utc(time).toISOString() : 'now',
    // true to show the oldest first
    asc: asc === 'true',
    // the page size
    show: COUNTS.includes(Number(show)) ? Number(show) : 50,
  }
}

/**
 * Returns the time some milliseconds after another.
 *
 * @param {string} time - an ISO time, read to the millisecond
 * @param {number} ms
 * @returns {string} an ISO time
 */
function addMillis(time, ms) {
  return new Date(Date.parse(time) + ms).toISOString()
}

export default {
  name: 'RerunBatchesView',

  components: {
    DropList,
    HelpButton,
    Job,
    RunArgs,
    State,
    StatesSelect,
    TimeInput,
    Timestamp,
    Toggle,
    TriangleIcon,
    WordsInput,
  },

  data() {
    return {
      COUNTS,
      // the batches read, newest first, null until the first page is read
      batches: null,
      // true while the server has older batches
      more: false,
      loading: false,
      // changed to make the states and page size boxes again with the values from the url
      queryKey: 0,
      ...urlToFilters(this.$route.query),
    }
  },

  created() {
    // the page reads nothing from the summary, so it takes the smallest scope there is
    setSummaryScope({types: ['agent_conn']})
    this.restart()
  },

  beforeDestroy() {
    window.clearTimeout(this.timer)
    this.page = null
  },

  computed: {
    // the batches listed, newest first, none when no state is picked
    listed() {
      return this.noStates ? [] : this.batches || []
    },

    // the listed batches in the order they're shown
    rows() {
      return this.asc ? this.listed.slice().reverse() : this.listed
    },

    // the earliest and latest start times of the listed batches
    showing() {
      return [last(this.listed), this.listed[0]]
        .map(batch => batch && formatTime(batch.time, store.state.timeZone))
    },

    // the args filter as the rows highlight it
    selected() {
      return this.args && arrayToArgs(this.args)
    },

    // the states box has every state unticked, which the server has no param for
    noStates() {
      return this.states !== null && this.states.length === 0
    },

    // the params which have the server filter the list
    filters() {
      return [
        ...(this.keywords || []).map(word => ['job', word]),
        ...(this.args || []).map(arg => ['arg', arg]),
        ...(this.states || []).map(state => ['state', state]),
        ...toPairs(pickBy({
          user: join(this.user, ' '),
          run_id: join(this.runId, ' '),
        })),
      ]
    },

    // the params of a read of the list
    params() {
      // until leaves out its own time, so it's a millisecond on
      const until = this.time === 'now' ? [] : [['until', addMillis(this.time, 1)]]
      return [...this.filters, ['limit', this.show], ...until]
    },

    // the url query which keeps the filters, without the empty ones
    urlQuery() {
      return pickBy({
        keywords: joinWords(this.keywords),
        args: joinWords(this.args),
        states: joinWords(this.states),
        user: joinWords(this.user),
        run_id: joinWords(this.runId),
        time: this.time === 'now' ? undefined
          : formatTime(this.time, 'UTC', URL_TIME).replace('.000Z', 'Z'),
        asc: this.asc ? 'true' : undefined,
        show: this.show === 50 ? undefined : String(this.show),
      })
    },
  },

  watch: {
    // the navbar link, back and forward change the url while the page stays
    '$route'(to) {
      // a url written from the filters leaves the text in the box as typed
      if (!isEqual(to.query, this.urlQuery)) {
        Object.assign(this.$data, urlToFilters(to.query))
        // the states and page size boxes only read their values when they're made
        this.queryKey++
      }
    },

    params(params, old) {
      if (!isEqual(params, old))
        this.restart()
    },

    // replaced so that back leaves the page instead of undoing the filters
    urlQuery(query) {
      if (!isEqual(this.$route.query, query))
        this.$router.replace({ query })
    },
  },

  methods: {
    sortStates,

    request,

    /**
     * Adds an arg of a row to the args filter, or takes it out.
     *
     * @param {string} param
     * @param {string} arg
     * @returns {void}
     */
    toggle(param, arg) {
      // a word typed without a value isn't an arg to keep
      const typed = pickBy(arrayToArgs(this.args || []), value => value !== null)
      const args = toggleArg(typed, param, arg)
      this.args = args && argsToArray(args)
    },

    /**
     * Takes the time from its box, or says that what was typed isn't a time.
     *
     * @param {string} time - `now`, or an ISO time if the box could read it
     * @returns {void}
     */
    setTime(time) {
      if (time === 'now' || !isNaN(Date.parse(time)))
        this.time = time
      else
        store.state.errors.push('Time is not a date and time the page can read')
    },

    /**
     * Moves the time to just before the oldest batch listed.
     *
     * @returns {void}
     */
    earlier() {
      this.time = addMillis(last(this.batches).time, -1)
    },

    /**
     * Moves the time a page later, or to now if that page reaches the newest batch.
     *
     * @returns {Promise<void>}
     */
    async later() {
      const url = api.getRerunBatchesUrl(undefined, [
        ...this.filters,
        ['limit', this.show],
        ['since', addMillis(this.time, 1)],
        ['order', 'asc'],
      ])
      // the page is oldest first, so its last batch is its newest
      await this.request(url, {}, ({ batches, more }) => {
        this.time = more && batches.length > 0 ? last(batches).time : 'now'
      })
    },

    /**
     * Reads the first page afresh, dropping the replies still in flight.
     *
     * @returns {void}
     */
    restart() {
      window.clearTimeout(this.timer)
      // null once the page is left, which drops the replies in flight
      this.page = {unfinished: true, read: false}
      // the rows stay until the reply, with nothing older to show till then
      this.more = false
      this.readFirstPage()
    },

    /**
     * Reads the newest batches, and again later, sooner while any of them may still change.
     *
     * @returns {Promise<void>}
     */
    async readFirstPage() {
      const page = this.page
      const url = api.getRerunBatchesUrl(undefined, this.params)
      await this.request(url, {}, ({ batches, more }) => {
        page.unfinished = batches.some(isUnfinished)
        // a page with no batches can't move the cursor on
        const hasOlder = more && batches.length > 0
        if (!page.read) {
          page.read = true
          this.batches = batches
          this.more = hasOlder
        }
        else {
          // rows pushed off the first page by new batches stay, ones it no longer matches go
          const oldest = hasOlder ? number(last(batches)) : -Infinity
          this.batches = batches.concat(this.batches.filter(batch => number(batch) < oldest))
          this.more = this.more && hasOlder
        }
      })
      if (page === this.page)
        this.timer = window.setTimeout(
          this.readFirstPage, page.unfinished ? POLL_INTERVAL : IDLE_POLL_INTERVAL)
    },

    /**
     * Reads the next page of older batches.
     *
     * @returns {Promise<void>}
     */
    async showOlder() {
      this.loading = true
      const url = api.getRerunBatchesUrl(last(this.batches).id, this.params)
      await this.request(url, {}, ({ batches, more }) => {
        // a reread may have brought some of them in already
        this.batches = unionBy(this.batches, batches, 'id')
        this.more = more && batches.length > 0
      })
      this.loading = false
    },
  },
}
</script>

<style lang="scss" scoped>
@import '@/styles/controls.scss';

th, td {
  text-align: left;
  vertical-align: baseline;
}

.user {
  cursor: pointer;

  &:hover {
    text-decoration: underline;
  }
}

td .counts {
  flex-wrap: wrap;
  gap: 4px 2ch;
}

// room for 200 batches beside the arrow
.controls .counts {
  width: 7em;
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
