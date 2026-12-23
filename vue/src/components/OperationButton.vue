<template lang="pug">
  span(
    class="operation"
    :class="{ button: button }"
    v-on:mousedown="doOperation()"
  ) {{ operation }}
</template>

<script>
import { capitalize } from 'lodash'
import ConfirmationModal from '@/components/ConfirmationModal'
import { getUrlForOperation } from '@/api.js'
import { showNewRun } from '@/page'
import Vue from 'vue'

function titleCapitalize(string) {
  return string.split(' ').map(capitalize).join(' ')
}

export default {
  props: ['operation', 'run_id', 'button'],

  methods: {
    doOperation() {
      const message = titleCapitalize(this.operation) + ' ' + this.run_id + '?'
      const url = getUrlForOperation(this.operation, this.run_id)
      const fn = () =>
        fetch(url, { method: 'POST' })
          .then(async (response) => {
            if (response.ok)
              // Got a hint to nav to a new run.
              // FIXME: Don't nav; users don't like it.  Show the new run instead.
              showNewRun(this.$router, await response.json())
          })

      const Class = Vue.extend(ConfirmationModal)
      const modal = new Class({propsData: {message, ok: fn}})
      // Mount and add the modal.  The modal destroys and removes itself.
      modal.$mount()
      this.$root.$el.appendChild(modal.$el)
    },

  },

}
</script>

<style scoped>
.operation {
  text-transform: capitalize;
}

.button {
  background: $global-button-color;
  padding: 6px 8px 6px 8px;
  margin: 0 3px;
  border-radius: 3px;
  border: 1px solid #aaa;
  font-size: 85%;
  text-transform: uppercase;
  white-space: nowrap;
  cursor: default;
}

.button:hover {
  background: #90e0a0;
}

</style>
