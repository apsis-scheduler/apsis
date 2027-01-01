import { columnWidth, dragWidth, layoutColumns, loadWidths, MIN_WIDTH, savedWidth, saveWidths, STRETCH_MIN_WIDTH } from '@/columns'

const KEY = 'apsis.runsList.columnWidths'

describe('column widths', () => {
  test('bad or unavailable storage loads none', () => {
    localStorage.setItem(KEY, '{')
    expect(loadWidths(KEY)).toEqual({})

    const getItem = jest.spyOn(Storage.prototype, 'getItem').mockImplementation(() => { throw new Error('denied') })
    const setItem = jest.spyOn(Storage.prototype, 'setItem').mockImplementation(() => { throw new Error('full') })
    expect(loadWidths(KEY)).toEqual({})
    saveWidths(KEY, {job: 500})
    getItem.mockRestore()
    setItem.mockRestore()
  })

  test('a column takes its saved width else its default', () => {
    expect(columnWidth({job: 500}, 'job')).toBe(500)
    expect(columnWidth({}, 'arg:date')).toBeGreaterThan(0)
  })

  test('columns scale up together to fill a box with room to spare', () => {
    const columns = ['job', 'arg:date', 'run']
    const bases = columns.map(column => columnWidth({job: 300}, column))
    const box = (bases[0] + bases[1] + bases[2]) * 2
    expect(layoutColumns(columns, {job: 300}, box)).toEqual({width: box, stretching: false, cols: bases.map(base => base * 2)})
  })

  test('a box too narrow for every column shrinks job and args columns with no saved width', () => {
    const columns = ['job', 'arg:date', 'run']
    const run = columnWidth({}, 'run')
    expect(layoutColumns(columns, {}, 300)).toEqual({width: STRETCH_MIN_WIDTH * 2 + run, stretching: true, cols: [null, null, run]})
    expect(layoutColumns(columns, {job: 300, 'arg:date': 200}, 300)).toEqual({width: 500 + run, stretching: false, cols: [300, 200, run]})
  })

  test('a dragged column saves the width that draws it as wide as it was dragged', () => {
    const columns = ['job', 'args', 'run']
    const others = columnWidth({}, 'args') + columnWidth({}, 'run')
    const drawn = (width, box) => layoutColumns(columns, {job: savedWidth(width, others, box)}, box).cols[0]
    expect(drawn(500, 1000)).toBeCloseTo(500)
    // the other columns no longer fit beside it in the box
    expect(drawn(900, 1000)).toBe(900)
  })

  test('dragging moves the right edge by whole pixels down to the minimum', () => {
    expect(dragWidth(200, 30.4)).toBe(230)
    expect(dragWidth(200, -50)).toBe(150)
    expect(dragWidth(200, -500)).toBe(MIN_WIDTH)
  })
})
