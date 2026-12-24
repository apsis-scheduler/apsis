import Vue from 'vue'
import { shallow } from 'vue-test-utils'
import Navbar from '@/components/navbar'
import router from '@/router'

const flush = () => new Promise(resolve => setTimeout(resolve))

describe('navbar', () => {
  test('shows the user from whoami', async () => {
    global.fetch = jest.fn(async () => ({ ok: true, json: async () => ({ user: 'aaronf' }) }))
    const wrapper = shallow(Navbar, { stubs: ['router-link'] })
    await flush()
    expect(wrapper.text()).toContain('aaronf')
  })

  test('shows Batches as current on the batches list and on a batch', async () => {
    global.fetch = jest.fn(() => new Promise(() => {}))
    const vm = new Vue({ router, render: h => h(Navbar) }).$mount()
    for (const path of ['/batches', '/batches/b41']) {
      await router.push(path)
      await vm.$nextTick()
      const current = Array.from(vm.$el.querySelectorAll('.router-link-active'), a => a.textContent.trim())
      expect(current).toEqual(['Batches'])
    }
    vm.$destroy()
  })

  test('logs a failed whoami fetch', async () => {
    const err = new Error('down')
    global.fetch = jest.fn(async () => { throw err })
    const log = jest.spyOn(console, 'log').mockImplementation(() => {})
    const wrapper = shallow(Navbar, { stubs: ['router-link'] })
    await flush()
    expect(log).toHaveBeenCalledWith(err)
    expect(wrapper.vm.user).toBe(null)
    log.mockRestore()
  })
})
