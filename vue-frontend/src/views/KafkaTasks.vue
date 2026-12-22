<script setup>
import { computed, ref } from 'vue'
import { Pencil, Play, Pause, Plus, RefreshCw, Trash2, Send } from '@lucide/vue'
import { authStore } from '../stores/auth'
import { useAccess, keyPath } from '../composables/access'
import { toastSuccess, toastError } from '../composables/toast'
import AccessPanel from '../components/AccessPanel.vue'

const tasks = ref([]), tables = ref([]), keyword = ref(''), status = ref('')
const form = ref(null), editing = ref(false), test = ref(null)
const { request, reload, loading, error, run, save } = useAccess(async get => {
  const [a,b] = await Promise.all([get('kafka/tasks'),get('super-tables')])
  tasks.value = a.data
  tables.value = b.data
})
const visible = computed(() => tasks.value.filter(t => (!status.value || status.value === String(t.enabled))
  && [t.id,t.topic,t.groupId,t.dataSourceId,...t.productKeys].some(v => v.toLowerCase().includes(keyword.value.toLowerCase()))))
function edit(t) {
  editing.value = !!t
  form.value = t ? {...t, brokers:t.brokers.join(', '), productKeys:[...t.productKeys]} :
    { id:'',dataSourceId:'',topic:'',brokers:'',groupId:'',offset:'EARLIEST',sourceTimeZone:'Asia/Shanghai',
      securityProtocol:'SASL_SSL',saslMechanism:'SCRAM-SHA-256',enabled:true,productKeys:[] }
}
function connection() {
  const { brokers,topic,groupId,offset,securityProtocol,saslMechanism } = form.value
  return { brokers:brokers.split(',').map(s=>s.trim()).filter(Boolean),topic,groupId,offset,securityProtocol,saslMechanism }
}
function validate() {
  run(async () => {
    await request('kafka/task/validate','post',connection())
    toastSuccess('连接参数格式正确，未测试 Broker 连通性')
  })
}
function submit() {
  const {id,...data} = form.value
  if (!data.productKeys.length) return toastError('请至少选择一张超级表')
  save('kafka/tasks/'+keyPath(id), editing.value?'put':'post',{...data,...connection()},'任务配置已保存',()=>{form.value=null})
}
function toggle({id,...data}) {
  save('kafka/tasks/'+keyPath(id),'put',{...data,enabled:!data.enabled},data.enabled?'任务配置已停用':'任务配置已启用')
}
function remove(t) {
  if (confirm('确定删除 Kafka 任务「'+t.id+'」？')) save('kafka/tasks/'+keyPath(t.id),'delete',undefined,'任务已删除')
}
function simulate(t) {
  const table = tables.value.find(v=>v.id===t.productKeys[0])
  if (!table) return toastError('找不到对应超级表')
  const properties = Object.entries(table.attributes).map(([k,v])=>({
    'device.prop.key':k,'device.prop.ts':new Date().toISOString(),
      'device.prop.value':{DOUBLE:1.5,INT64:1,STRING:'sample',BOOL:true}[v.dataType],
  }))
  test.value = { id:t.id, body: JSON.stringify({productKey:table.id,deviceKey:'test-01',deviceName:'测试设备',properties},null,2) }
}
function send() {
  run(async()=>{
    const data = JSON.parse(test.value.body)
    if (data === null || typeof data !== 'object' || Array.isArray(data)) throw Error('请输入 JSON 对象')
    const result = await request('kafka/ingest','post',data,{taskId:test.value.id})
    toastSuccess('已确认写入 '+result.data.storedPoints+' 个数据点')
    test.value=null
  })
}
</script>
<template>
  <div class="access">
    <header><h2>Kafka 接入任务</h2><div class="tools">
      <button title="刷新" :disabled="loading" @click="reload"><RefreshCw /></button>
      <button class="primary" :disabled="loading" @click="edit()"><Plus />新增任务</button>
    </div></header>
    <div class="tools"><input type="search" placeholder="搜索任务、Topic 或产品键" v-model.trim="keyword" />
      <select v-model="status" aria-label="配置状态"><option value="">全部配置状态</option><option value="true">已启用</option><option value="false">已停用</option></select>
    </div>
    <p v-if="error" class="err">{{ error }}</p>
    <p v-if="loading" class="empty">加载中…</p>
    <p v-else-if="!visible.length" class="empty">暂无匹配的接入任务</p>
    <div v-else class="scroll"><table>
      <thead><tr><th>任务 / 数据源</th><th>Topic / 消费组</th><th>Broker</th><th>超级表</th><th>配置状态</th><th>操作</th></tr></thead>
      <tbody><tr v-for="t in visible" :key="t.id">
        <td>{{ t.id }}<small>{{ t.dataSourceId }}</small></td><td>{{ t.topic }}<small>{{ t.groupId }}</small></td>
        <td>{{ t.brokers.join('、') }}</td><td>{{ t.productKeys.join('、') }}</td>
        <td :class="{good:t.enabled}">{{ t.enabled?'已启用':'已停用' }}</td>
        <td><div class="tools">
          <button title="编辑任务" @click="edit(t)"><Pencil /></button>
          <button :title="t.enabled?'停用':'启用'" @click="toggle(t)"><component :is="t.enabled?Pause:Play" /></button>
          <button v-if="authStore.hasPermission('HISTORY_DATA')" :disabled="!t.enabled" title="模拟写入" @click="simulate(t)"><Send /></button>
          <button title="删除任务" class="danger" @click="remove(t)"><Trash2 /></button>
        </div></td>
      </tr></tbody>
    </table></div>
    <AccessPanel v-if="form" :title="editing?'编辑 Kafka 任务':'新增 Kafka 任务'" @close="form=null">
      <form @submit.prevent="submit">
        <div class="grid">
          <label>任务 ID<input v-model.trim="form.id" pattern="[a-zA-Z0-9_\-]{1,128}" required :readonly="editing" /></label>
          <label>数据源 ID<input v-model.trim="form.dataSourceId" pattern="[a-zA-Z0-9_\-]{1,128}" required :readonly="editing" /></label>
          <label>Topic<input v-model.trim="form.topic" required /></label>
          <label>消费组<input v-model.trim="form.groupId" required /></label>
          <label style="grid-column:1/-1">Broker 地址（英文逗号分隔）<input v-model="form.brokers" placeholder="broker.example.com:9093" required /></label>
          <label>安全协议<select v-model="form.securityProtocol"><option>SASL_SSL</option><option>SASL_PLAINTEXT</option></select></label>
          <label>认证机制<select v-model="form.saslMechanism"><option>SCRAM-SHA-256</option><option>SCRAM-SHA-512</option></select></label>
          <label>起始偏移<select v-model="form.offset"><option value="EARLIEST">最早</option><option value="LATEST">最新</option></select></label>
          <label>数据源时区<input required v-model.trim="form.sourceTimeZone" /></label>
        </div>
        <h4>关联超级表</h4>
        <div class="tools"><router-link v-if="!tables.length" to="/tables">先创建超级表</router-link>
          <label class="check" v-for="t in tables" :key="t.id"><input type="checkbox" v-model="form.productKeys" :value="t.id" />{{ t.name }} ({{ t.id }})</label>
        </div>
        <footer>
          <label class="check" style="margin-right:auto"><input type="checkbox" v-model="form.enabled" />启用任务</label>
          <button type="button" @click="validate">校验连接参数</button><button type="button" @click="form=null">取消</button>
          <button class="primary">保存任务</button>
        </footer>
      </form>
    </AccessPanel>
    <AccessPanel v-if="test" :title="'模拟写入 · '+test.id" @close="test=null">
      <p class="err">提交会实际登记设备和测点，并写入当前项目的历史数据。</p>
      <textarea v-model="test.body" rows="16" aria-label="设备报文" />
      <footer><button @click="test=null">取消</button><button class="primary" @click="send"><Send />确认写入</button></footer>
    </AccessPanel>
  </div>
</template>
