<script setup>
import AccessPanel from './AccessPanel.vue'
defineProps({ device: Object })
defineEmits(['close'])
</script>
<template>
  <AccessPanel :title="device.name || device.sequences[0]?.deviceName || '设备详情'" @close="$emit('close')">
    <small>设备 ID：{{ device.deviceInstanceId }}</small>
    <p v-if="device.productKey">超级表：{{ device.productKey }}　设备键：{{ device.deviceKey }}　登记的本体实例：{{ device.ontologyInstanceId || '未指定' }}</p>
    <h4>测点 · {{ device.sequences.length }}</h4>
    <div v-if="device.sequences.length" class="scroll"><table>
      <thead><tr><th>属性</th><th>测点 ID</th><th>类别</th><th>最近数据</th></tr></thead>
      <tbody><tr v-for="s in device.sequences" :key="s.sequenceId"><td>{{ s.attributeName || s.instanceName }}</td><td>{{ s.sequenceId }}</td><td>{{ s.categoryName || s.categoryId }}</td><td>{{ s.lastDataTime || '暂无数据' }}</td></tr></tbody>
    </table></div>
    <template v-for="[label,list] in [['预测方案',device.forecastTasks],['异常检测方案',device.anomalyTasks]]" :key="label">
      <h4>{{ label }} · {{ list.length }}</h4>
      <p v-for="t in list" :key="t.taskId">{{ t.taskName }} · {{ t.status === 'ENABLED' ? '已启用' : '已停用' }}<small>{{ t.taskId }}</small></p>
    </template>
    <h4>关联事件 · {{ device.events.length }}</h4>
    <p v-for="e in device.events" :key="e.eventId">{{ e.eventName || e.eventId }} · {{ e.eventType }}<small>{{ e.eventTime }}　{{ e.eventId }}</small></p>
  </AccessPanel>
</template>
