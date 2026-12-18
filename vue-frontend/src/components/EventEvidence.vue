<script setup>
import { computed } from 'vue'

const props = defineProps({ context: { type: Object, required: true } })
const curves = computed(() => {
  const evidence = props.context.curveEvidence
  const groups = new Map()
  function add(name, time, value) {
    if (!Number.isFinite(time) || !Number.isFinite(value)) return
    if (!groups.has(name)) groups.set(name, [])
    groups.get(name).push({ time, value })
  }
  if (evidence?.source === 'forecast') {
    evidence.timestampsMs.forEach((time, i) => add('预测值', time, evidence.values[i]))
  } else {
    for (const p of evidence?.points || []) {
      add(p.sequenceId, Date.parse(p.timestamp + 'Z'), p.value ?? p.rawValue)
    }
  }
  return Array.from(groups, ([name, samples]) => {
    samples.sort((a, b) => a.time - b.time)
    let low = Infinity
    let high = -Infinity
    for (const { value } of samples) {
      low = Math.min(low, value)
      high = Math.max(high, value)
    }
    const start = props.context.windowStartMs
    const duration = props.context.windowEndMs - start
    const points = samples.map(({ time, value }) => {
      const x = duration ? 4 + 592 * (time - start) / duration : 300
      const y = high === low ? 60 : 114 - 108 * (value - low) / (high - low)
      return { x, y }
    })
    return { name, low, high, points }
  })
})
</script>

<template>
  <section v-if="context.windowStartMs != null">
    <strong>{{ context.curveEvidence?.source === 'forecast' ? '预测窗口' : '异常窗口' }}（UTC）</strong>
    <p>{{ new Date(context.windowStartMs).toISOString() }} 至 {{ new Date(context.windowEndMs).toISOString() }}</p>
    <div v-for="curve in curves" :key="curve.name">
      {{ curve.name }} · 最小值 {{ curve.low }} · 最大值 {{ curve.high }}
      <svg viewBox="0 0 600 120" width="100%" role="img" :aria-label="curve.name + '随时间变化'">
        <polyline v-if="curve.points.length > 1" :points="curve.points.map(p => [p.x, p.y].join(',')).join(' ')"
                  fill="none" stroke="#2563eb" stroke-width="2" />
        <circle v-else :cx="curve.points[0].x" :cy="curve.points[0].y" r="3" fill="#2563eb" />
      </svg>
    </div>
    <p v-if="!curves.length">{{ context.curveEvidence?.unavailable ? '曲线查询失败' : '窗口内暂无数值样本' }}</p>
  </section>
  <section v-if="context.relatedEvents?.length">
    <strong>历史相关事件</strong>
    <ul>
      <li v-for="event in context.relatedEvents" :key="event.eventId">
        {{ event.eventTime }} · {{ event.eventName }}（{{ event.eventId }}）
      </li>
    </ul>
  </section>
</template>
