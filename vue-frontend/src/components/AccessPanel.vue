<script setup>
import { X } from '@lucide/vue'
import { onMounted, ref } from 'vue'
defineProps({ title: String })
defineEmits(['close'])
const panel = ref()
onMounted(() => panel.value.focus())
</script>

<template>
  <Teleport to="body">
    <div class="access access-shade" @keydown.esc="$emit('close')">
      <section ref="panel" class="access-panel" tabindex="-1" role="dialog" aria-modal="true" :aria-label="title">
        <header><h3>{{ title }}</h3><button title="关闭" aria-label="关闭" @click="$emit('close')"><X /></button></header>
        <slot />
      </section>
    </div>
  </Teleport>
</template>
