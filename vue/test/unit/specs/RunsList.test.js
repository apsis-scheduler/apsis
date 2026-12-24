import { sum } from 'lodash'
import Vue from 'vue'
import RunsList from '@/components/RunsList'
import { columnWidth, loadWidths } from '@/columns'
import store from '@/store.js'

Vue.component('router-link', { render: h => h('a') })

// jsdom has no resize observer so tests resize the box by hand
window.ResizeObserver = class {
  constructor(callback) { this.callback = callback }
  observe() {}
  disconnect() { this.callback = null }
}

function resizeBox(vm, width) {
  vm.boxObserver.callback([{contentRect: {width}}])
  return vm.$nextTick()
}

function colWidths(vm) {
  return Array.from(vm.$el.querySelectorAll('col'), col => parseFloat(col.style.width))
}

function mountRunsList(propsData) {
  store.state.runs = new Map([['r1', {
    run_id: 'r1',
    job_id: 'test/job',
    args: {fruit: 'mango'},
    labels: ['daily'],
    state: 'success',
    times: {schedule: '2026-10-14T12:00:00Z'},
    time_key: '2026-10-14T12:00:00Z',
    group_key: 'C test/job',
  }]])
  return new (Vue.extend(RunsList))({ propsData }).$mount()
}

describe('RunsList.vue', () => {
  it('toggles a label filter when a label is clicked', async () => {
    const vm = mountRunsList({})
    const queries = []
    vm.$on('query', query => queries.push(query))

    vm.$el.querySelector('.job-label').click()
    await vm.$nextTick()
    expect(queries.pop().labels).toEqual(['daily'])
    expect(vm.$el.querySelector('.job-label.selected')).not.toBe(null)

    vm.$el.querySelector('.job-label').click()
    await vm.$nextTick()
    expect(queries.pop().labels).toBe(null)
  })

  it('adds an arg filter when an arg is clicked', async () => {
    for (const argColumnStyle of ['combined', 'separate']) {
      const vm = mountRunsList({argColumnStyle})
      vm.$el.querySelector('.col-args .run-arg, .arg-value').click()
      await vm.$nextTick()
      expect(vm.args).toEqual({fruit: 'mango'})
    }
  })

  it('does not filter when the click ends a text selection', async () => {
    const getSelection = jest.spyOn(window, 'getSelection').mockReturnValue({isCollapsed: false})
    for (const argColumnStyle of ['combined', 'separate']) {
      const vm = mountRunsList({argColumnStyle})
      vm.$el.querySelector('.job-label').click()
      vm.$el.querySelector('.col-args .run-arg, .arg-value').click()
      await vm.$nextTick()
      expect(vm.labels).toBe(null)
      expect(vm.args).toBe(null)
    }
    getSelection.mockRestore()
  })

  it('ignores clicks and highlights nothing when the filter controls are hidden', async () => {
    for (const argColumnStyle of ['combined', 'separate']) {
      const query = {args: {fruit: 'mango'}, labels: ['daily']}
      const vm = mountRunsList({argColumnStyle, query, jobControls: false, runControls: false})
      vm.$el.querySelector('.job-label').click()
      vm.$el.querySelector('.col-args .run-arg, .arg-value').click()
      await vm.$nextTick()
      expect(vm.labels).toEqual(['daily'])
      expect(vm.args).toEqual({fruit: 'mango'})
      expect(vm.$el.querySelector('.job-label.selected, .run-arg.selected, .arg-value.selected')).toBe(null)
    }
  })

  it('links a run in a rerun batch to the batch page and adds nothing to other runs', () => {
    const link = {
      props: ['to'],
      render(h) { return h('a', {attrs: {'data-to': JSON.stringify(this.to)}}, this.$slots.default) },
    }
    const run = (run_id, hour) => [run_id, {
      run_id, job_id: 'test/job', args: {}, state: 'success', times: {}, time_key: hour, group_key: run_id,
    }]
    const [id, inBatch] = run('r2', '12')
    store.state.runs = new Map([run('r1', '11'), [id, {...inBatch, rerun_batch: {id: 'b2'}}]])
    const vm = new (Vue.extend(RunsList))({components: {'router-link': link}}).$mount()

    const [batched, other] = vm.$el.querySelectorAll('td.col-run')
    const anchor = batched.querySelector('.rerun-batch a')
    expect(anchor.textContent).toBe('b2')
    expect(JSON.parse(anchor.getAttribute('data-to'))).toEqual({name: 'rerun-batch', params: {batch_id: 'b2'}})
    expect(other.children.length).toBe(1)
  })

  it('resizes a column by dragging its header edge and resets it on double click', async () => {
    const vm = mountRunsList({})
    const col = () => vm.$el.querySelector('col').style.width
    const handle = vm.$el.querySelector('th.col-job .col-resizer')
    const start = col()

    // a click without a drag saves nothing
    handle.dispatchEvent(new MouseEvent('mousedown', {clientX: 100}))
    window.dispatchEvent(new MouseEvent('mouseup'))
    expect(localStorage.length).toBe(0)

    handle.dispatchEvent(new MouseEvent('mousedown', {clientX: 100}))
    window.dispatchEvent(new MouseEvent('mousemove', {clientX: 160}))
    window.dispatchEvent(new MouseEvent('mouseup'))
    await vm.$nextTick()
    expect(col()).toBe(columnWidth({}, 'job') + 60 + 'px')
    expect(mountRunsList({}).$el.querySelector('col').style.width).toBe(col())

    handle.dispatchEvent(new MouseEvent('dblclick'))
    await vm.$nextTick()
    expect(col()).toBe(start)
    expect(mountRunsList({}).$el.querySelector('col').style.width).toBe(start)
  })

  it('gives the spare room to job and args columns until each gets a width', async () => {
    for (const argColumnStyle of ['combined', 'separate']) {
      localStorage.clear()
      const vm = mountRunsList({argColumnStyle})
      const cols = vm.$el.querySelectorAll('col')
      const headers = Array.from(vm.$el.querySelectorAll('thead th'))
      const stretched = () => headers.filter((th, i) => cols[i].style.width === '').map(th => th.className)
      const args = argColumnStyle === 'combined' ? 'col-args' : 'col-arg'
      expect(stretched()).toEqual(['col-job', args])
      expect(vm.$refs.table.style.minWidth).toBe('100%')
      // they can shrink below their defaults so the table fits a narrower window
      const defaults = vm.columns.reduce((width, column) => width + columnWidth({}, column.name), 0)
      expect(parseInt(vm.$refs.table.style.width)).toBeLessThan(defaults)

      for (const column of ['col-job', args]) {
        vm.$el.querySelector(`th.${column} .col-resizer`).dispatchEvent(new MouseEvent('mousedown', {clientX: 0}))
        window.dispatchEvent(new MouseEvent('mousemove', {clientX: 20}))
        window.dispatchEvent(new MouseEvent('mouseup'))
        await vm.$nextTick()
      }
      expect(stretched()).toEqual([])
      expect(vm.$refs.table.style.minWidth).toBe('')
    }
    localStorage.clear()
  })

  it('keeps a width another tab saved', () => {
    const handle = (vm, column) => vm.$el.querySelector(`th.col-${column} .col-resizer`)
    const drag = (vm, column, dx) => {
      handle(vm, column).dispatchEvent(new MouseEvent('mousedown', {clientX: 0}))
      window.dispatchEvent(new MouseEvent('mousemove', {clientX: dx}))
      window.dispatchEvent(new MouseEvent('mouseup'))
    }
    const [a, b] = [mountRunsList({}), mountRunsList({})]
    drag(a, 'job', 50)
    drag(b, 'run', 30)
    expect(loadWidths()).toEqual({job: columnWidth({}, 'job') + 50, run: columnWidth({}, 'run') + 30})

    handle(a, 'job').dispatchEvent(new MouseEvent('dblclick'))
    expect(loadWidths()).toEqual({run: columnWidth({}, 'run') + 30})
  })

  it('fills a box with room to spare by scaling every column alike', async () => {
    for (const argColumnStyle of ['combined', 'separate']) {
      localStorage.clear()
      const vm = mountRunsList({argColumnStyle})
      const bases = vm.columns.map(column => columnWidth({}, column.name))
      await resizeBox(vm, sum(bases) * 2)
      expect(vm.$refs.table.style.width).toBe(sum(bases) * 2 + 'px')
      expect(vm.$refs.table.style.minWidth).toBe('')
      expect(colWidths(vm)).toEqual(bases.map(base => base * 2))

      // job and args shrink again once the box is too narrow for every column
      await resizeBox(vm, sum(bases) - 1)
      expect(colWidths(vm).slice(0, 3)).toEqual([NaN, NaN, columnWidth({}, 'run')])
      expect(vm.$refs.table.style.minWidth).toBe('100%')

      const observer = vm.boxObserver
      vm.$destroy()
      expect(observer.callback).toBe(null)
    }
  })

  it('keeps a dragged column as wide as the mouse left it while the table fills the box', async () => {
    localStorage.clear()
    const vm = mountRunsList({})
    const box = sum(vm.columns.map(column => columnWidth({}, column.name))) * 2
    await resizeBox(vm, box)
    const handle = vm.$el.querySelector('th.col-args .col-resizer')
    const width = columnWidth({}, 'args') * 2 - 150

    handle.dispatchEvent(new MouseEvent('mousedown', {clientX: 500}))
    window.dispatchEvent(new MouseEvent('mousemove', {clientX: 350}))
    const dragged = colWidths(vm)
    expect(dragged[1]).toBe(width)
    expect(sum(dragged)).toBeCloseTo(box)
    expect(vm.$refs.table.style.width).toBe(box + 'px')
    // the other columns share the rest in proportion
    expect(dragged[0] / dragged[2]).toBeCloseTo(columnWidth({}, 'job') / columnWidth({}, 'run'))

    window.dispatchEvent(new MouseEvent('mouseup'))
    await vm.$nextTick()
    expect(colWidths(vm)).toEqual(dragged)
    const other = mountRunsList({})
    await resizeBox(other, box)
    expect(colWidths(other)).toEqual(dragged)

    handle.dispatchEvent(new MouseEvent('dblclick'))
    await vm.$nextTick()
    expect(colWidths(vm)[1]).toBe(columnWidth({}, 'args') * 2)
    localStorage.clear()
  })

  it('scrolls the table in a pane only when asked', () => {
    const pane = propsData => mountRunsList(propsData).$el.querySelector('div.runlist').classList.contains('pane')
    expect(pane({})).toBe(false)
    expect(pane({fillWindow: true})).toBe(true)
  })
})
