const FAVICON = '/static/favicon.svg'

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
