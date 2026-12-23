import Vue from 'vue'
import RunTree from '@/components/RunTree'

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
  input.dispatchEvent(new Event('input'))
  input.dispatchEvent(new Event('change'))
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
    const leaves = Array.from({length: 49}, (_, i) => row('x' + i, 'b'))
    const vm = mount([row('a'), row('b', 'a'), ...leaves])
    expect(shown(vm)).toEqual([['a', 0, '50 below']])
    await click(vm, 'Expand test/a')
    expect(shown(vm)).toEqual([['a', 0, ''], ['b', 1, '49 below']])
    await click(vm, 'Expand All')
    expect(keys(vm).length).toBe(51)
    await click(vm, 'Collapse All')
    expect(keys(vm)).toEqual(['a'])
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

  test('rows whose parents go round in a loop are each shown once', () => {
    const rows = [row('a', 'a'), row('b', 'a'), row('c', 'd'), row('d', 'c'), row('e', 'd'), row('f')]
    expect(shown(mount(rows)))
      .toEqual([['f', 0, ''], ['a', 0, ''], ['b', 1, ''], ['c', 0, ''], ['d', 1, ''], ['e', 2, '']])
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

  test('the filter applies while typing', async () => {
    const vm = mount(ROWS)
    const input = vm.$el.querySelector('label input')
    input.value = 'report'
    input.dispatchEvent(new Event('input', {bubbles: true}))
    await Vue.nextTick()
    expect(keys(vm)).toEqual(['a', 'b', 'd'])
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
