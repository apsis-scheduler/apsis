import Vue from 'vue'
import RunTree from '@/components/RunTree'

jest.useFakeTimers()

// jsdom's own frames don't follow the fake timers
window.requestAnimationFrame = callback => window.setTimeout(callback, 16)

function row(key, parent, job_id = 'test/' + key) {
  return {key, parent, job_id}
}

// a is above b and c, b is above d, and e sits under a row that isn't there
const ROWS = [
  row('a', undefined, 'prices/load'),
  row('b', 'a', 'options/build'),
  row('c', 'a', 'symbols/check'),
  row('d', 'b', 'options/Report'),
  row('e', 'missing', 'prices/export'),
]

function mount(rows) {
  return new Vue({
    data: {rows},
    render(h) {
      return h(RunTree, {
        props: {rows: this.rows},
        scopedSlots: {row: ({ row }) => h('span', {class: 'key'}, row.key)},
      })
    },
  }).$mount()
}

// replaces the rows with new objects that have the same keys
async function refresh(vm) {
  vm.rows = vm.rows.map(r => ({...r}))
  await Vue.nextTick()
}

// the key, depth and count text of each row shown
function shown(vm) {
  return Array.from(vm.$el.querySelectorAll('li'), li => [
    li.querySelector('.key').textContent,
    parseInt(li.style.paddingLeft) / 24,
    li.querySelector('.below').textContent.trim(),
  ])
}

const keys = vm => shown(vm).map(([key]) => key)

// draws the rows expand all held back
async function drawRest() {
  jest.runAllTimers()
  await Vue.nextTick()
}

// a tree of one row with `count` rows under one under it, so that it starts closed
const deepRows = count => [
  row('a'), row('b', 'a'), ...Array.from({length: count}, (_, i) => row('x' + i, 'b')),
]

function button(vm, label) {
  return Array.from(vm.$el.querySelectorAll('button'))
    .find(b => b.getAttribute('aria-label') === label || b.textContent.trim() === label)
}

async function click(vm, label) {
  button(vm, label).click()
  await Vue.nextTick()
}

async function filter(vm, text) {
  const input = vm.$el.querySelector('label input')
  input.value = text
  input.dispatchEvent(new Event('input', {bubbles: true}))
  await Vue.nextTick()
}

describe('RunTree', () => {
  test('rows are indented under their parents', () => {
    expect(shown(mount(ROWS))).toEqual([['a', 0, ''], ['b', 1, ''], ['d', 2, ''], ['c', 1, ''], ['e', 0, '']])
    expect(shown(mount([]))).toEqual([])
  })

  test('closing a row hides the rows under it and counts them', async () => {
    const vm = mount(ROWS)
    await click(vm, 'Collapse prices/load')
    expect(shown(vm)).toEqual([['a', 0, '3 below'], ['e', 0, '']])
    await click(vm, 'Expand prices/load')
    expect(keys(vm)).toEqual(['a', 'b', 'd', 'c', 'e'])
  })

  test('many rows start closed below the top level, and all open or close together', async () => {
    const vm = mount(deepRows(49))
    expect(shown(vm)).toEqual([['a', 0, '50 below']])
    await click(vm, 'Expand test/a')
    expect(shown(vm)).toEqual([['a', 0, ''], ['b', 1, '49 below']])
    await click(vm, 'Expand All')
    await drawRest()
    expect(keys(vm).length).toBe(51)
    await click(vm, 'Collapse All')
    expect(keys(vm)).toEqual(['a'])
  })

  test('expand all shows the first rows at once and the rest after', async () => {
    const vm = mount(deepRows(100))
    await click(vm, 'Expand All')
    expect(keys(vm)).toEqual(['a', 'b', ...Array.from({length: 48}, (_, i) => 'x' + i)])
    await drawRest()
    expect(keys(vm).length).toBe(102)

    // rows already drawn are not taken out and put back
    const last = vm.$el.querySelector('li:last-child')
    await click(vm, 'Expand All')
    expect(vm.$el.querySelector('li:last-child')).toBe(last)
    expect(keys(vm).length).toBe(102)
  })

  for (const [how, interrupt, expected] of [
    ['the rows are replaced', async vm => { vm.rows = deepRows(80); await Vue.nextTick() }, 82],
    ['a filter is typed', vm => filter(vm, 'x9'), 13],
    ['Collapse All is pressed', vm => click(vm, 'Collapse All'), 1],
  ])
    test(`the tree is right if ${how} while the rest of expand all waits`, async () => {
      const vm = mount(deepRows(100))
      await click(vm, 'Expand All')
      expect(keys(vm).length).toBe(50)
      await interrupt(vm)
      await drawRest()
      expect(keys(vm).length).toBe(expected)
    })

  test('a tree destroyed while the rest of expand all waits draws no more', async () => {
    const error = jest.spyOn(console, 'error')
    const vm = mount(deepRows(100))
    await click(vm, 'Expand All')
    vm.$destroy()
    await drawRest()
    expect(keys(vm).length).toBe(50)
    expect(error).not.toHaveBeenCalled()
    error.mockRestore()
  })

  test('rows opened or closed one at a time stay that way when the rows are replaced', async () => {
    const vm = mount(ROWS)
    await click(vm, 'Collapse options/build')
    await refresh(vm)
    expect(keys(vm)).toEqual(['a', 'b', 'c', 'e'])

    await click(vm, 'Collapse All')
    await click(vm, 'Expand prices/load')
    await refresh(vm)
    expect(keys(vm)).toEqual(['a', 'b', 'c', 'e'])
  })

  test('a folded row starts closed and opens with the rest', async () => {
    const vm = mount([row('a'), {...row('b', 'a'), folded: true}, row('c', 'b')])
    expect(shown(vm)).toEqual([['a', 0, ''], ['b', 1, '1 below']])
    await click(vm, 'Expand All')
    expect(keys(vm)).toEqual(['a', 'b', 'c'])
  })

  test('a folded row is not counted below the rows above it', async () => {
    const vm = mount([row('a'), {...row('g', 'a'), folded: true}, row('b', 'g'), row('c', 'g')])
    await click(vm, 'Collapse test/a')
    expect(shown(vm)).toEqual([['a', 0, '2 below']])
  })

  test('a filter that matches nothing says so', async () => {
    const vm = mount(ROWS)
    const none = () => vm.$el.querySelector('.none')
    expect(none()).toBe(null)
    await filter(vm, 'zzz')
    expect(none().textContent).toBe('No jobs match.')
  })

  test('the job name filter shows matching rows with the rows above them', async () => {
    const vm = mount(ROWS)
    await click(vm, 'Collapse prices/load')
    await filter(vm, 'report')
    expect(keys(vm)).toEqual(['a', 'b', 'd'])
    // nothing opens or closes while filtering
    expect(Array.from(vm.$el.querySelectorAll('button'), b => [b.textContent.trim(), b.disabled]))
      .toEqual([['Expand All', true], ['Collapse All', true]])
    await filter(vm, 'PRICES exp')
    expect(keys(vm)).toEqual(['e'])
    await filter(vm, '')
    expect(keys(vm)).toEqual(['a', 'e'])
  })
})
