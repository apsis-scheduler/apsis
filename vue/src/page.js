import store from '@/store'

const FAVICON = '/static/favicon.svg'

// ms from the end of one read of unfinished rerun batches to the next
export const POLL_INTERVAL = 3000
// ms to the next read of the batches list when nothing on its first page is unfinished
export const IDLE_POLL_INTERVAL = 15000

/**
 * Calls `use` with the JSON reply of a request, or shows the error, unless the page moved on.
 * A method of a view, whose `page` is replaced when the view moves on.
 *
 * @param {URL} url
 * @param {Object} options - for `fetch`
 * @param {function(Object): void} use
 * @param {function(): void} [missing] - called on a 404 instead of showing the error
 * @returns {Promise<void>}
 */
export async function request(url, options, use, missing) {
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
}

/**
 * Sets the page title to `parts` followed by "apsis", skipping empty parts.
 *
 * @param {...(string | null | undefined)} parts - most specific first
 */
export function setTitle(...parts) {
  document.title = [...parts.filter(p => p), 'apsis'].join(' - ')
}

/**
 * Sets the page favicon to an svg element, or to the apsis icon if null.
 *
 * @param {SVGSVGElement | null} svg - must carry its own xmlns attribute
 */
export function setFavicon(svg) {
  document.querySelector('link[rel="icon"]').href = svg
    ? 'data:image/svg+xml,' + encodeURIComponent(svg.outerHTML)
    : FAVICON
}

/**
 * Goes to the run that an operation reply asks to show, if any.
 *
 * @param {{push: function(Object): *}} router
 * @param {{show_run_id: (string|undefined)}} reply
 * @returns {void}
 */
export function showNewRun(router, reply) {
  if (reply.show_run_id)
    router.push({ name: 'run', params: { run_id: reply.show_run_id } })
}
