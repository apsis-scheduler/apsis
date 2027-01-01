<template lang="pug">
span
  | {{ parts.before }}
  template(v-if="parts.batchId")
    router-link.run-link(
      :to="{ name: 'rerun-batch', params: { batch_id: parts.batchId } }"
    ) {{ parts.batchId }}
    | {{ parts.after }}

</template>

<script>
export default {
  name: 'BatchMessage',
  props: {
    message: {type: String, required: true},
  },

  computed: {
    /**
     * Splits the message around the batch id after "rerun batch".
     *
     * @returns {{before: string, batchId: (string|undefined), after: (string|undefined)}}
     */
    parts() {
      const match = this.message.match(/^([^]*?\brerun batch )(b[1-9][0-9]*)\b([^]*)$/)
      const [before, batchId, after] = match ? match.slice(1) : [this.message]
      return {before, batchId, after}
    },
  },
}
</script>
