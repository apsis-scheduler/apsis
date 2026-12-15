import Vue from 'vue'

Vue.config.productionTip = false

// jsdom has no text selection
window.getSelection = () => ({isCollapsed: true})

// jsdom has no resize observer
window.ResizeObserver = class { observe() {} unobserve() {} disconnect() {} }
