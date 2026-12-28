<script setup>
import { ref, computed } from 'vue'
import { Plus, Pencil, Trash2, RefreshCw, ChevronRight, ChevronDown } from '@lucide/vue'
import { authStore } from '../stores/auth'
import { useAccess, keyPath } from '../composables/access'
import TableEditor from '../components/TableEditor.vue'
import TableTemplates from '../components/TableTemplates.vue'
import AccessPanel from '../components/AccessPanel.vue'
import DeviceDetail from '../components/DeviceDetail.vue'
import { toastError } from '../composables/toast'

const tables = ref([]), tasks = ref([]), categories = ref([])
const keyword = ref(''), onlyTables = ref(false), onlyDevices = ref(false)
const expanded = ref(new Set())
const editor = ref(null), device = ref(null), detail = ref(null), templateTable = ref(null)
const { reload, loading, error, request, save, run } = useAccess(async get => {
  const [tree, list, cats] = await Promise.all([get('table-tree'),get('kafka/tasks'),get('semantic/categories/query','post',{})])
  tables.value = tree.data
  tasks.value = list.data
  categories.value = cats.data.filter(c => c.confirmStatus === 'CONFIRMED')
})
const visible = computed(() => {
  const match = (...values) => values.some(v => v?.toLowerCase().includes(keyword.value.trim().toLowerCase()))
  return tables.value.filter(t => !onlyTables.value || !t.ontologyObjectId).map(t => {
    const tableMatch = match(t.name,t.id,t.displayName)
    const devices = t.children.filter(d => (tableMatch || match(d.displayName,d.deviceInstanceId,...d.deviceKeys,...d.deviceNames))
      && (!onlyDevices.value || (!d.ontologyInstanceId && !d.sequences.some(s => s.graphDeviceId || s.timeseriesNodeId))))
    return { t, devices, tableMatch }
  }).filter(row => row.devices.length || (row.tableMatch && !onlyDevices.value))
})
const collapsed = ref(new Set())
function isOpen(id) {
  return onlyDevices.value || keyword.value ? !collapsed.value.has(id) : expanded.value.has(id)
}
function toggle(id) {
  if (onlyDevices.value || keyword.value) {
    if (collapsed.value.has(id)) collapsed.value.delete(id)
    else collapsed.value.add(id)
    return
  }
  if (expanded.value.has(id)) expanded.value.delete(id)
  else expanded.value.add(id)
}
function saveTable(key, body) {
  save('super-tables/'+keyPath(key),editor.value.id ? 'put':'post',body,'超级表已保存',()=>{editor.value=null})
}
function remove(t) {
  if (confirm('删除超级表「'+t.name+'」？')) save('super-tables/'+keyPath(t.id),'delete',undefined,'超级表已删除')
}
function editDevice(t,d) {
  const available = tasks.value.filter(task => task.productKeys.includes(t.id))
  if (!available.length) return toastError('请先为此超级表配置 Kafka 接入任务')
  device.value = { t, available, id:d?.id, taskId:d?.taskId || available[0].id, deviceKey:d?.deviceKey || '',
    name:d?.name || '', tags:{...d?.tags}, ontologyInstanceId:d?.ontologyInstanceId || '', ontologyInstanceName:d?.ontologyInstanceName || '' }
}
function saveDevice() {
  const { id, taskId, name, deviceKey, t, ontologyInstanceId, ontologyInstanceName, tags } = device.value
  const values = {}
  for (const [key,type] of Object.entries(t.tags)) {
    const v = tags[key]
    if (v == null || v === '') continue
    if (type === 'INT64' && !Number.isSafeInteger(Number(v))) return toastError('标签 '+key+' 需要安全整数')
    values[key] = ['DOUBLE','INT64'].includes(type) ? Number(v) : v
  }
  save(id ? 'devices/'+keyPath(id) : 'devices',id?'put':'post',
    {taskId,productKey:t.id,deviceKey,name,tags:values,ontologyInstanceId:ontologyInstanceId||null,ontologyInstanceName:ontologyInstanceName||null},
    '子表已保存',()=>{ expanded.value.add(t.id); device.value=null })
}
function show(id) {
  run(async()=>{ detail.value = (await request('devices/'+keyPath(id))).data })
}
</script>
<template>
  <div class="access">
    <header><h2>时序表管理</h2><div class="tools">
      <button :disabled="loading" title="刷新" @click="reload"><RefreshCw /></button>
      <button class="primary" :disabled="loading" @click="editor={}"><Plus />新增超级表</button>
    </div></header>
    <div class="tools">
      <input v-model="keyword" type="search" placeholder="搜索表名、产品键或设备" />
      <label class="check"><input type="checkbox" v-model="onlyTables" />未关联本体对象</label>
      <label class="check"><input type="checkbox" v-model="onlyDevices" />未关联本体实例</label>
    </div>
    <p class="err" v-if="error">{{ error }}</p>
    <p v-if="loading" class="empty">加载中…</p>
    <p v-else-if="!visible.length" class="empty">暂无匹配的时序表</p>
    <div v-else class="scroll"><table>
      <thead><tr><th>超级表 / 子表</th><th>测点</th><th>本体对象 / 实例</th><th>操作</th></tr></thead>
      <tbody v-for="{t,devices} in visible" :key="t.id">
        <tr>
          <td><button class="link" @click="toggle(t.id)"><component :is="isOpen(t.id) ? ChevronDown : ChevronRight" />{{ t.displayName || t.name }} ({{ devices.length }})</button><small>{{ t.id }}</small></td>
          <td>{{ Object.keys(t.attributes).join('、') }}</td>
          <td>{{ t.ontologyObjectId || '未关联' }}</td>
          <td><div class="tools">
            <button @click="editDevice(t)"><Plus />子表</button>
            <button @click="templateTable=t">模板配置</button>
            <button title="编辑超级表" @click="editor=t"><Pencil /></button>
            <button title="删除超级表" class="danger" @click="remove(t)"><Trash2 /></button>
          </div></td>
        </tr>
        <template v-if="isOpen(t.id)">
          <tr v-for="d in devices" :key="d.id">
            <td style="padding-left:38px">{{ d.displayName }}<small>{{ d.deviceKey }}</small></td>
            <td>{{ d.sequences.length }} 个已登记</td>
            <td>{{ d.ontologyInstanceId || d.sequences.find(s=>s.graphDeviceId)?.graphDeviceId || '未关联' }}</td>
            <td><div class="tools">
              <button @click="editDevice(t,d)">编辑子表</button>
              <button v-if="authStore.hasPermission('TASK_INFO')" @click="show(d.deviceInstanceId)">详情</button>
            </div></td>
          </tr>
          <tr v-if="!devices.length"><td colspan="4">暂无子表</td></tr>
        </template>
      </tbody>
    </table></div>
    <TableTemplates v-if="templateTable" :key="templateTable.id" :table="templateTable"
      :can-manage-tasks="authStore.hasPermission('TASK_INFO')" @close="templateTable=null" />
    <TableEditor v-if="editor" :table="editor" :categories="categories" @close="editor=null" @save="saveTable" />
    <AccessPanel v-if="device" :title="(device.id?'编辑':'新增')+'子表 · '+device.t.name" @close="device=null">
      <form @submit.prevent="saveDevice">
        <div class="grid">
          <label>接入任务<select v-model="device.taskId" :disabled="!!device.id"><option v-for="a in device.available" :key="a.id">{{ a.id }}</option></select></label>
          <label>设备键<input v-model.trim="device.deviceKey" required :readonly="!!device.id" /></label>
          <label>设备名称<input v-model.trim="device.name" required /></label>
          <label>本体实例 ID<input v-model.trim="device.ontologyInstanceId" @input="device.ontologyInstanceName = ''" /></label>
          <label v-if="device.ontologyInstanceId">本体实例名称<input v-model.trim="device.ontologyInstanceName" /></label>
          <label v-for="(type,key) in device.t.tags" :key="key">{{ key }} ({{ type }})
            <select v-if="type==='BOOL'" v-model="device.tags[key]"><option value="">未设置</option><option :value="true">是</option><option :value="false">否</option></select>
            <input v-else :type="type==='STRING'?'text':'number'" :step="type==='INT64'?1:'any'" v-model="device.tags[key]" />
          </label>
        </div>
        <footer><button type="button" @click="device=null">取消</button><button class="primary">保存子表</button></footer>
      </form>
    </AccessPanel>
    <DeviceDetail v-if="detail" :device="detail" @close="detail=null" />
  </div>
</template>
