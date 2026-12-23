import router from '@/router'
import RerunBatchView from '@/views/RerunBatchView'

jest.mock('@/websocket.js', () => ({
  Socket: class { open() {} close() {} },
}))

test('list pages set the title and other pages leave it to the view', async () => {
  for (const [path, title] of [['/agents', 'agents'], ['/jobs', 'jobs'], ['/runs', 'runs'], ['/batches', 'batches']]) {
    await router.push(path)
    expect(document.title).toEqual(title + ' - apsis')
  }
  document.title = 'r1 - apsis'
  await router.push('/runs/r1')
  expect(document.title).toEqual('r1 - apsis')
})

test('a rerun batch page takes its batch id from the path', () => {
  const { route } = router.resolve('/batches/b41')
  expect([route.name, route.params]).toEqual(['rerun-batch', {batch_id: 'b41'}])
  const [record] = route.matched
  expect([record.components.default, record.props.default]).toEqual([RerunBatchView, true])
})
