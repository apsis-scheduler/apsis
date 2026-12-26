<template lang="pug">
div
  h1 Batches

  div.filters.row-centered
    label.filter
      | Filter jobs:
      //- the box itself only emits on enter or on leaving it
      SearchInput(v-model="filter" @input.native="filter = $event.target.value")
    RunArgs(
      v-if="args"
      :args="args"
      clickable
      :selected="args"
      @click="(param, arg) => args = toggleArg(args, param, arg)"
    )

  div(v-if="batches === null") Loading batches.
  div(v-else-if="batches.length === 0") No rerun batches.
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
        td {{ batch.user }}
        td
          .counts.row-centered
            span.row-centered(v-for="state in sortStates(Object.keys(batch.counts))" :key="state")
              | {{ batch.counts[state] }}&nbsp;
              State(:state="state" name)

  button.older(v-if="more" :disabled="loading" @click="showOlder")
    | {{ loading ? 'Loading...' : 'Show older' }}

</template>

<script>
import { compact, isEqual, isMatch, last, pickBy, unionBy } from 'lodash'

import * as api from '@/api'
import Job from '@/components/Job'
import RunArgs from '@/components/RunArgs'
import SearchInput from '@/components/SearchInput'
import State from '@/components/State'
import Timestamp from '@/components/Timestamp'
import { IDLE_POLL_INTERVAL, POLL_INTERVAL, request } from '@/page'
import {
  argsToArray, arrayToArgs, isComplete, joinWords, matchKeywords, sortStates, splitWords, toggleArg,
} from '@/runs'
import { setSummaryScope } from '@/summary.js'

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
 * @returns {{filter: string, args: Object<string, string | null> | null}}
 */
function urlToFilters({ keywords, args }) {
  return {
    // the text of the job search box
    filter: (splitWords(keywords) || []).join(' '),
    // only batches with these args are shown, null for all
    args: args ? arrayToArgs(splitWords(args)) : null,
  }
}

export default {
  name: 'RerunBatchesView',

  components: {
    Job,
    RunArgs,
    SearchInput,
    State,
    Timestamp,
  },

  data() {
    return {
      // the batches read, newest first, null until the first page is read
      batches: null,
      // true while the server has older batches
      more: false,
      loading: false,
      ...urlToFilters(this.$route.query),
    }
  },

  created() {
    // the page reads nothing from the summary, so it takes the smallest scope there is
    setSummaryScope({types: ['agent_conn']})
    // null once the page is left, which drops the replies in flight
    this.page = {unfinished: true}
    this.readFirstPage()
  },

  beforeDestroy() {
    window.clearTimeout(this.timer)
    this.page = null
  },

  computed: {
    // the rows which pass the job search and the args filter
    matching() {
      const words = this.filter.toLowerCase().split(' ')
      return this.batches.filter(batch =>
        matchKeywords(words, batch.job_id.toLowerCase()) && isMatch(batch.args, this.args))
    },

    // the url query which keeps the filters, without the empty ones
    urlQuery() {
      return pickBy({
        keywords: joinWords(compact(this.filter.split(' '))),
        args: joinWords(this.args === null ? null : argsToArray(this.args)),
      })
    },
  },

  watch: {
    // the navbar link, back and forward change the url while the page stays
    '$route'(to) {
      // a url written from the filters leaves the text in the box as typed
      if (!isEqual(to.query, this.urlQuery))
        Object.assign(this.$data, urlToFilters(to.query))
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
     * Reads the newest batches, and again later, sooner while any of them may still change.
     *
     * @returns {Promise<void>}
     */
    async readFirstPage() {
      const page = this.page
      await this.request(api.getRerunBatchesUrl(), {}, ({ batches, more }) => {
        page.unfinished = batches.some(isUnfinished)
        if (this.batches === null) {
          this.batches = batches
          // a page with no batches can't move the cursor on
          this.more = more && batches.length > 0
        }
        else
          // rows pushed off the first page by new batches stay
          this.batches = unionBy(batches, this.batches, 'id')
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
        await this.request(api.getRerunBatchesUrl(last(this.batches).id), {}, ({ batches, more }) => {
          const shown = this.matching.length
          this.batches = this.batches.concat(batches)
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
th, td {
  text-align: left;
  vertical-align: baseline;
}

.filters {
  flex-wrap: wrap;
  gap: 4px 2ch;
  margin-bottom: 8px;
}

.filter {
  display: inline-flex;
  align-items: center;
  gap: 1ch;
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
