<script setup>
import { computed, ref } from 'vue'
import { RefreshCw, Monitor } from '@lucide/vue'
import { useAccess, keyPath } from '../composables/access'
import DeviceDetail from '../components/DeviceDetail.vue'

const data = ref(null)
const device = ref(null)
const keyword = ref('')
const { loading, error, reload, request, run } = useAccess(async get => {
  const overview = (await get('overview')).data || {}
  data.value = {
    ...overview,
    forecastTasks: overview.forecastTasks || [],
    anomalyTasks: overview.anomalyTasks || [],
    categories: overview.categories || [],
    constraintGroups: overview.constraintGroups || [],
    devices: overview.devices || [],
  }
})
const matches = computed(() => data.value?.devices.filter(d =>
  [d.displayName,d.deviceInstanceId,...(d.deviceKeys || [])].some(v => v?.toLowerCase().includes(keyword.value.trim().toLowerCase()))))
const groups = [['forecastTasks','预测方案'],['anomalyTasks','异常检测方案'],['categories','设备类别'],['constraintGroups','约束组']]
function open(id) {
  run(async () => { device.value = (await request('devices/' + keyPath(id))).data })
}
</script>
<template>
  <div class="access">
    <header><h2>分析概况</h2><button :disabled="loading" @click="reload"><RefreshCw />刷新</button></header>
    <p v-if="error" class="err">{{ error }}</p>
    <p v-if="loading">正在读取分析概况…</p>
    <template v-else-if="data">
      <div class="stats">
        <div>参与分析的设备<strong>{{ data.deviceCount }}</strong></div>
        <div v-for="[k,title] in groups" :key="k">{{ title }}<strong>{{ data[k].length }}</strong></div>
      </div>
      <header><h3>关联设备</h3><div class="tools"><input type="search" v-model="keyword" placeholder="搜索设备名称、ID 或设备键" /></div></header>
      <div class="access-grid">
        <button v-for="d in matches" :key="d.deviceInstanceId" class="device" @click="open(d.deviceInstanceId)">
          <b><Monitor /> {{ d.displayName }}</b><span>{{ d.deviceKeys.join(' / ') }} · {{ d.sequences.length }} 个测点</span><small>{{ d.deviceInstanceId }}</small>
        </button>
      </div>
      <p class="empty" v-if="!matches.length">{{ keyword ? '未找到匹配设备' : '暂无参与分析的设备' }}</p>
      <h4>配置明细</h4>
      <details v-for="[k,title] in groups" :key="k">
        <summary>{{ title }} · {{ data[k].length }}</summary>
        <p v-if="!data[k].length" class="empty">暂无{{ title }}</p>
        <div v-else class="scroll"><table>
          <thead><tr><th>名称 / 标识</th><th>配置</th><th>状态</th></tr></thead>
          <tbody><tr v-for="(it,i) in data[k]" :key="i">
            <td>{{ it.taskName || it.displayName || it.categoryName || it.name || it.ruleSetId }}<small>{{ it.taskId || it.categoryId || it.id || it.ruleInstanceId }}</small></td>
            <td v-if="it.taskId">{{ it.modelKey || it.methods?.join('、') }} · {{ it.runIntervalSeconds ? it.runIntervalSeconds+' 秒' : '动态调度' }}</td>
            <td v-else-if="k === 'categories'">{{ it.dataType || '—' }}{{ it.defaultUnit ? ' · ' + it.defaultUnit : '' }}</td>
            <td v-else>{{ it.memberCount }} 条约束</td>
            <td v-if="k === 'categories'">{{ it.confirmStatus || '—' }}</td>
            <td v-else>{{ it.status || it.effectiveStatus || it.confirmStatus }}</td>
          </tr></tbody>
        </table></div>
      </details>
    </template>
    <DeviceDetail v-if="device" :device="device" @close="device=null" />
  </div>
</template>
