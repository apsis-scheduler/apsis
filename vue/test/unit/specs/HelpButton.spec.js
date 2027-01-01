import Vue from 'vue'
import HelpButton from '@/components/HelpButton'

describe('HelpButton', () => {
  it('opens its text toward the middle of the window', async () => {
    const vm = new (Vue.extend(HelpButton))().$mount()
    // jsdom has no layout so the ? is put across the window by hand
    const openAt = async x => {
      vm.$el.getBoundingClientRect = () => ({left: x * window.innerWidth})
      vm.$el.querySelector('div').click()
      await vm.$nextTick()
      return vm.$el.querySelector('.popup').classList
    }
    expect(await openAt(0.75)).toContain('leftward')
    vm.$el.querySelector('#under').click()
    expect(await openAt(0.25)).not.toContain('leftward')
  })
})
