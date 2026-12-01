import { formatElapsed } from '@/time'

describe('formatElapsed', () => {
  it('carries rounded seconds into minutes', () => {
    expect(formatElapsed(59.4)).toEqual('0:59')
    expect(formatElapsed(59.6)).toEqual('1:00')
  })

  it('carries rounded seconds into hours', () => {
    expect(formatElapsed(3599.4)).toEqual('59:59')
    expect(formatElapsed(3599.6)).toEqual('1:00:00')
    expect(formatElapsed(7199.6)).toEqual('2:00:00')
    expect(formatElapsed(3725.4)).toEqual('1:02:05')
  })
})
