<template lang="pug">
div
  h1 Batches

  div.controls
    div
      .label Job:
      WordsInput(v-model="job")
    div
      .label States:
      StatesSelect(:key="statesKey" v-model="states")
    div
      .label Started by:
      WordsInput(v-model="user")
    div
      .label From run:
      WordsInput(v-model="runId")
    div
      .label Since:
      WordsInput(v-model="since")
    div
      .label Until:
      WordsInput(v-model="until")
    div(v-if="args")
      .label Args:
      RunArgs(
        :args="args"
        clickable
        :selected="args"
        @click="(param, arg) => args = toggleArg(args, param, arg)"
      )

  div(v-if="batches === null") Loading batches.
  div(v-else-if="batches.length === 0 && filters.length === 0") No rerun batches.
  div(v-else-if="matching.length === 0")
    | No batches match.{{ more ? ' Older batches are not loaded yet.' : '' }}
  table.widetable(v-else)
    thead
      tr
        th Batch
        th Job
        th Started
        th By
        th States
    tbody
      tr(v-for="batch in matching" :key="batch.id")
        td: router-link.run-link(
          :to="{ name: 'rerun-batch', params: { batch_id: batch.id } }"
        ) {{ batch.id }}
        td: div.wrap-job
          Job(:job-id="batch.job_id")
          | {{ ' ' }}
          RunArgs(
            :args="batch.args"
            clickable
            :selected="args"
            @click="(param, arg) => args = toggleArg(args, param, arg)"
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
import {
  intersection, isEqual, isMatch, join, last, pickBy, toPairs, unionBy,
} from 'lodash'

import * as api from '@/api'
import Job from '@/components/Job'
import RunArgs from '@/components/RunArgs'
import State from '@/components/State'
import StatesSelect from '@/components/StatesSelect'
import Timestamp from '@/components/Timestamp'
import WordsInput from '@/components/WordsInput'
import { IDLE_POLL_INTERVAL, POLL_INTERVAL, request } from '@/page'
import {
  STATES, argsToArray, arrayToArgs, isComplete, joinWords, sortStates, splitWords, toggleArg,
} from '@/runs'
import store from '@/store.js'
import { setSummaryScope } from '@/summary.js'
import { parseTime } from '@/time'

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
 * Reads the filters from a URL query.
 *
 * @param {Object<string, string>} query
 * @returns {{job: string[] | null, states: string[] | null, user: string[] | null,
 *   runId: string[] | null, since: string[] | null, until: string[] | null,
 *   args: Object<string, string | null> | null}}
 */
function urlToFilters({ keywords, states, user, run_id, since, until, args }) {
  const known = intersection(splitWords(states), STATES)
  return {
    // the words of each box, null when empty
    job: splitWords(keywords),
    user: splitWords(user),
    runId: splitWords(run_id),
    since: splitWords(since),
    until: splitWords(until),
    // the states picked, null for all
    states: known.length > 0 ? known : null,
    // only batches with these args are shown, null for all
    args: args ? arrayToArgs(splitWords(args)) : null,
  }
}

/**
 * Converts a typed time to UTC, or returns other text as it is.
 *
 * @param {string} text
 * @param {boolean} end - true for the end of a range, which takes in the whole of a bare date
 * @param {string} timeZone
 * @returns {string}
 */
function toUTC(text, end, timeZone) {
  const time = parseTime(text, end, timeZone)
  // the server rejects what can't be read here
  return time && time.isValid() ? time.tz('UTC').format() : text
}

export default {
  name: 'RerunBatchesView',

  components: {
    Job,
    RunArgs,
    State,
    StatesSelect,
    Timestamp,
    WordsInput,
  },

  data() {
    return {
      // the batches read, newest first, null until the first page is read
      batches: null,
      // true while the server has older batches
      more: false,
      loading: false,
      // changed to make the states box again with the states from the url
      statesKey: 0,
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
    // the rows which pass the args filter, none when no state is picked
    matching() {
      return this.noStates ? [] : this.batches.filter(batch => isMatch(batch.args, this.args))
    },

    // the states box has every state unticked, which the server has no param for
    noStates() {
      return this.states !== null && this.states.length === 0
    },

    // the params which have the server filter the list
    filters() {
      const timeZone = store.state.timeZone
      return [
        ...(this.job || []).map(word => ['job', word]),
        ...(this.states || []).map(state => ['state', state]),
        ...toPairs(pickBy({
          user: join(this.user, ' '),
          run_id: join(this.runId, ' '),
          since: toUTC(join(this.since, ' '), false, timeZone),
          until: toUTC(join(this.until, ' '), true, timeZone),
        })),
      ]
    },

    // the url query which keeps the filters, without the empty ones
    urlQuery() {
      return pickBy({
        keywords: joinWords(this.job),
        states: joinWords(this.states),
        user: joinWords(this.user),
        run_id: joinWords(this.runId),
        since: joinWords(this.since),
        until: joinWords(this.until),
        args: joinWords(this.args === null ? null : argsToArray(this.args)),
      })
    },
  },

  watch: {
    // the navbar link, back and forward change the url while the page stays
    '$route'(to) {
      // a url written from the filters leaves the text in the box as typed
      if (!isEqual(to.query, this.urlQuery)) {
        Object.assign(this.$data, urlToFilters(to.query))
        // the states box only reads its value when it's made
        this.statesKey++
      }
    },

    filters(filters, old) {
      if (!isEqual(filters, old))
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
    toggleArg,

    request,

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
      const url = api.getRerunBatchesUrl(undefined, this.filters)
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
     * Reads pages of older batches until one has a batch to show or there are no more.
     *
     * @returns {Promise<void>}
     */
    async showOlder() {
      this.loading = true
      let again = true
      while (again) {
        // stays false if the read fails or the page is left
        again = false
        const url = api.getRerunBatchesUrl(last(this.batches).id, this.filters)
        await this.request(url, {}, ({ batches, more }) => {
          const shown = this.matching.length
          // a reread may have brought some of them in already
          this.batches = unionBy(this.batches, batches, 'id')
          this.more = more && batches.length > 0
          // the page may have only batches which the filters leave out
          again = this.more && this.matching.length === shown
        })
      }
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
