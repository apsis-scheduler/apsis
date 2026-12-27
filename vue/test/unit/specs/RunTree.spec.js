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

function mount(rows, size) {
  return new Vue({
    data: {rows},
    render(h) {
      return h(RunTree, {
        props: {rows: this.rows, size},
        scopedSlots: {row: ({ row }) => h('span', {class: 'key'}, row.key)},
      })
    },
  }).$mount()
}

// the key, depth and count text of each row shown
function shown(vm) {
  return Array.from(vm.$el.querySelectorAll('li'), li => [
    li.querySelector('.key').textContent,
    parseInt(li.querySelector('.indent').style.width) / 24,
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
  test('rows open and close one at a time or all together', async () => {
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

  test('the job name filter shows matching rows with the rows above them', async () => {
    const vm = mount(ROWS)
    await filter(vm, 'report')
    expect(keys(vm)).toEqual(['a', 'b', 'd'])
    await filter(vm, 'zzz')
    expect(vm.$el.querySelector('.none').textContent).toBe('No jobs match.')
  })
})
