<template lang="pug">
  .base
    div(
      @click="toggle"
    )
      HelpIcon(
        :color="show ? '#b37' : '#d8d8d8'"
      ).icon
    .popup(v-if="show" :class="{ leftward }")
      slot
    //- Full-window underlay to capture clicks outside the droplist.
    #under(
      v-if="show"
      @click="show = false"
    )

</template>

<script>
import HelpIcon from '@/components/icons/HelpIcon'

export default {
  components: {
    HelpIcon,
  },

  data() {
    return {
      show: false,
      leftward: false,
    }
  },

  methods: {
    /**
     * Opens or closes the text, which opens toward the middle of the window.
     *
     * @returns {void}
     */
    toggle() {
      this.leftward = this.$el.getBoundingClientRect().left > window.innerWidth / 2
      this.show = !this.show
    },
  },
}
</script>

<style lang="scss" scoped>
@import 'src/styles/vars.scss';

.base {
  display: inline-block;
  vertical-align: middle;
}

.icon {
  width: 1em;
  height: 1em;
}

.popup {
  position: absolute;
  // above a table's sticky header
  z-index: 2;
  box-sizing: border-box;
  width: 28em;
  // half the window always fits on the side it opens to
  max-width: 50vw;
  text-align: left;
  white-space: normal;

  background-color: #f4f4f4;
  border: 3px solid #b37;
  border-radius: 8px;
  padding: 12px 20px;

  font-size: 90%;
  line-height: normal;

  // moved over by its own width, so that a scroll box around the button doesn't clip it
  &.leftward {
    transform: translateX(calc(-100% + 1em));
  }
}

#under {
  position: fixed;
  z-index: 2;
  left: 0;
  top: 0;
  width: 100%;
  height: 100%;
  opacity: 0;
}
</style>
