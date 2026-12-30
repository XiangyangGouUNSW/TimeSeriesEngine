<script setup>
import { computed, ref } from 'vue'
import AccessPanel from './AccessPanel.vue'
import DerivedExprInput from './DerivedExprInput.vue'
import { keyPath, useAccess } from '../composables/access'

const props = defineProps({ table: { type: Object, required: true }, canManageTasks: Boolean })
defineEmits(['close'])
const paths = {
  derived: 'derived-series-templates',
  anomaly: 'anomaly-task-templates',
  forecast: 'forecast-task-templates',
}
const kinds = { derived: '派生序列', anomaly: '异常检测', forecast: '时序预测' }
const kind = ref('derived')
const rows = ref([])
const form = ref(null)
const aggregations = {
  AVERAGE: '平均值', MAXIMUM: '最大值', MINIMUM: '最小值',
  COUNT: '计数', LATEST: '最新值', RATE: '变化率',
}
const methods = ['CONSTRAINT_CHECK', 'DISCRETE_OUTLIER', 'TREND_SHIFT', 'CAUSAL_PATTERN', 'MUTUAL_COUPLING', 'HISTORICAL_MATCH']
const attributes = computed(() => Object.entries(props.table.attributes))
const numeric = computed(() => attributes.value.filter(([, a]) =>
  ['DOUBLE', 'INT64'].includes(a.dataType) && a.seriesKind === 'CONTINUOUS'))
const { reload, loading, error, save } = useAccess(async get => {
  const current = kind.value
  const result = await get(paths[current], 'get', undefined, { productKey: props.table.id })
  if (current === kind.value) rows.value = result.data
})
async function select(value) {
  if (loading.value) return
  kind.value = value
  rows.value = []
  form.value = null
  await reload()
}
function edit(row) {
  const window = row?.windowAggregation ?? row?.movingAverage
  form.value = {
    templateId: row?.templateId,
    name: row?.templateName ?? row?.name ?? '',
    status: row?.status ?? 'ENABLED',
    key: row?.key ?? '',
    formula: row?.expression ? 'expression' : 'window',
    expression: row?.expression ? JSON.parse(JSON.stringify(row.expression)) :
      { binary: { operator: 'MULTIPLY', left: { key: '' }, right: { key: '' } } },
    source: window?.key ?? '',
    windowMs: window?.windowMs ?? 300000,
    minSamples: window?.minSamples ?? 1,
    aggregation: window?.aggregation ?? 'AVERAGE',
    targets: [...(row?.forecastAttributeKeys ?? row?.attributeKeys ?? [])],
    features: [...(row?.featureAttributeKeys ?? [])],
    methods: [...(row?.methods ?? [])],
    horizon: row?.forecastHorizon ?? '12',
    model: row?.modelKey ?? 'AUTO',
    original: row,
  }
}
function submit() {
  const f = form.value
  const row = f.original
  const body = { productKey: props.table.id, status: f.status }
  if (kind.value === 'derived') {
    for (const key of ['unit', 'propertyIri', 'description']) {
      if (row?.[key] != null) body[key] = row[key]
    }
    const window = { key: f.source, windowMs: f.windowMs, minSamples: f.minSamples }
    Object.assign(body, { key: f.key, name: f.name })
    if (f.formula === 'expression') body.expression = f.expression
    else if (row?.movingAverage && f.aggregation === 'AVERAGE') body.movingAverage = window
    else body.windowAggregation = { ...window, aggregation: f.aggregation }
  } else {
    for (const key of ['runIntervalSeconds', 'minimumPoints', 'warningRule',
      ...(kind.value === 'forecast' ? ['observationWindowMs'] : ['contextLength', 'slideStepMs', 'historyStartTime', 'historyEndTime'])]) {
      if (row?.[key] != null) body[key] = row[key]
    }
    body.templateName = f.name
    if (kind.value === 'forecast') {
      Object.assign(body, { forecastAttributeKeys: f.targets, featureAttributeKeys: f.features,
        forecastHorizon: f.horizon, modelKey: f.model })
    } else {
      Object.assign(body, { attributeKeys: f.targets, methods: f.methods })
    }
  }
  const path = paths[kind.value] + (f.templateId ? '/' + keyPath(f.templateId) : '')
  save(path, f.templateId ? 'put' : 'post', body, '超级表模板已保存', () => { form.value = null })
}
</script>

<template>
  <AccessPanel :title="'超级表模板 · ' + table.name" @close="$emit('close')">
    <div class="tools">
      <button v-for="(label, key) in kinds" v-show="key === 'derived' || canManageTasks" :key="key"
        :class="{ primary: kind === key }" :disabled="loading" @click="select(key)">{{ label }}</button>
      <button :disabled="loading" @click="edit()">新增{{ kinds[kind] }}</button>
    </div>
    <p v-if="error" class="err">{{ error }}</p>
    <table v-if="rows.length">
      <thead><tr><th>模板</th><th>状态</th><th>已生成 / 子表</th><th>操作</th></tr></thead>
      <tbody><tr v-for="row in rows" :key="row.templateId">
        <td>{{ row.templateName || row.name || row.key }}</td><td>{{ row.status }}</td>
        <td>{{ row.createdCount }} / {{ row.deviceCount }}</td>
        <td><button v-if="row.status !== 'DELETING' && (kind !== 'derived' || row.expression || row.movingAverage || row.windowAggregation)"
          :disabled="loading" @click="edit(row)">编辑</button></td>
      </tr></tbody>
    </table>
    <p v-else-if="!loading && !error">暂无模板</p>
    <form v-if="form" @submit.prevent="submit">
      <label>名称 <input v-model.trim="form.name" required /></label>
      <label>状态 <select v-model="form.status"><option>ENABLED</option><option>DISABLED</option></select></label>
      <template v-if="kind === 'derived'">
        <label>派生属性键 <input v-model.trim="form.key" required :disabled="!!form.templateId" /></label>
        <label>公式类型
          <select v-model="form.formula">
            <option value="window">窗口聚合</option>
            <option value="expression">四则运算</option>
          </select>
        </label>
        <DerivedExprInput v-if="form.formula === 'expression'" v-model="form.expression" by-key :options="numeric" />
        <template v-else>
        <label>源测点
          <select v-model="form.source" required><option value="">请选择</option>
            <option v-for="[key, attr] in numeric" :key="key" :value="key">{{ attr.name || key }}</option>
          </select>
        </label>
        <label>聚合方式
          <select v-model="form.aggregation">
            <option v-for="(label, value) in aggregations" :key="value" :value="value">{{ label }}</option>
          </select>
        </label>
        <label>窗口（毫秒） <input v-model.number="form.windowMs" type="number" min="1" required /></label>
        <label>最少样本数 <input v-model.number="form.minSamples" type="number" min="1" required /></label>
        </template>
      </template>
      <template v-else>
        <label>{{ kind === 'forecast' ? '预测目标测点' : '检测测点' }}
          <select v-model="form.targets" multiple required>
            <option v-for="[key, attr] in attributes" :key="key" :value="key">{{ attr.name || key }}</option>
          </select>
        </label>
        <template v-if="kind === 'forecast'">
          <label>协变量
            <select v-model="form.features" multiple>
              <option v-for="[key, attr] in attributes" :key="key" :value="key">{{ attr.name || key }}</option>
            </select>
          </label>
          <label>预测步数 <input v-model.trim="form.horizon" required /></label>
          <label>模型 <select v-model="form.model"><option>AUTO</option><option>DLINEAR</option><option>PATCHTST</option></select></label>
        </template>
        <label v-else>检测方法
          <select v-model="form.methods" multiple required><option v-for="m in methods" :key="m">{{ m }}</option></select>
        </label>
      </template>
      <div class="tools"><button type="button" @click="form = null">取消</button><button class="primary" type="submit">保存</button></div>
    </form>
  </AccessPanel>
</template>
