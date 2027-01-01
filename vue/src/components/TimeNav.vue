<script>
import TimeInput from '@/components/TimeInput'
import TriangleIcon from '@/components/icons/TriangleIcon'

/**
 * A time box with an arrow on each side to move earlier and later.
 *
 * Emits `input` with the time typed, and `earlier` and `later` for the arrows.
 */
export default {
  name: 'TimeNav',
  // functional, so that the panel's own styles reach the buttons
  functional: true,

  props: {
    // now, or a time as the time box gives it
    value: {type: String, required: true},
    // whether there is anything to move to that way
    earlier: {type: Boolean, default: false},
    later: {type: Boolean, default: false},
  },

  render(h, { props, listeners }) {
    // an arrow pointing one way, with its corners beside the box squared off
    const arrow = (direction, corner, enabled, move) => h('button', {
      style: `padding: 0 4px; border-top-${corner}-radius: 0; border-bottom-${corner}-radius: 0;`,
      attrs: {disabled: !enabled},
      on: {click: () => move()},
    }, [h(TriangleIcon, {props: {direction}})])

    return h('div', {style: 'display: flex; height: 100%;'}, [
      arrow('left', 'right', props.earlier, listeners.earlier),
      h(TimeInput, {props: {value: props.value}, on: {input: listeners.input}}),
      arrow('right', 'left', props.later, listeners.later),
    ])
  },
}
</script>
