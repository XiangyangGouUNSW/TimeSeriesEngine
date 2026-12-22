<script setup>
import { ref } from 'vue'
import { Plus, Trash2 } from '@lucide/vue'
import AccessPanel from './AccessPanel.vue'
import { toastError } from '../composables/toast'

const props = defineProps({ table: Object, categories: Array })
const emit = defineEmits(['close','save'])
const blank = () => ({ key:'', categoryId:'', dataType:'DOUBLE', seriesKind:'CONTINUOUS', samplingIntervalMs:1000, unit:'', graphAttributeName:'' })
const { children, displayName, attributes, tags, ...fields } = props.table
const form = ref({ timestampColumn:'time', ...fields })
const attrs = ref(attributes ? Object.entries(attributes).map(([key,v]) => ({ key,...v })) : [blank()])
const labels = ref(Object.entries(tags || {}).map(([key,type]) => ({ key,type })))
const types = ['DOUBLE','INT64','STRING','BOOL']
function categoryChanged(a) {
  const category = props.categories.find(c => c.categoryId === a.categoryId)
  if (!category) return
  a.dataType = category.dataType
  a.unit = category.defaultUnit || ''
  a.seriesKind = ['BOOL','STRING'].includes(a.dataType) ? 'DISCRETE' : 'CONTINUOUS'
}
function submit() {
  const { id,...body } = form.value
  if (['.','..'].includes(id) || id.includes('/')) return toastError('产品键不能是路径')
  for (const list of [attrs.value,labels.value]) {
    const names = list.map(a => a.key)
    if (names.some(n => !n) || new Set(names).size !== names.length) return toastError('测点键或标签名为空或重复')
  }
  body.attributes = Object.fromEntries(attrs.value.map(({key,...a}) => [key,{...a,graphAttributeName:a.graphAttributeName || null}]))
  body.tags = Object.fromEntries(labels.value.map(t => [t.key,t.type]))
  for (const k of ['graphId','ontologyVersionId','ontologyObjectId']) body[k] ||= null
  emit('save', id, body)
}
</script>
<template>
  <AccessPanel :title="table.id ? '编辑超级表' : '新增超级表'" @close="emit('close')">
    <form @submit.prevent="submit">
      <div class="grid">
        <label>产品键<input v-model.trim="form.id" maxlength="128" :readonly="!!table.id" required /></label>
        <label>表名<input v-model.trim="form.name" required /></label>
        <label>时间列<input v-model.trim="form.timestampColumn" required /></label>
        <label>图谱 ID<input v-model.trim="form.graphId" /></label>
        <label>本体版本 ID<input v-model.trim="form.ontologyVersionId" /></label>
        <label>本体对象 ID<input v-model.trim="form.ontologyObjectId" @input="form.ontologyObjectName = ''" /></label>
        <label v-if="form.ontologyObjectId">本体对象名称<input v-model.trim="form.ontologyObjectName" /></label>
      </div>
      <h4>测点 · {{ attrs.length }}</h4>

      <div v-for="(a,i) in attrs" :key="i" class="row-edit">
        <label>属性键<input v-model.trim="a.key" required /></label>
        <label>旧时序类别（可选）<select v-model="a.categoryId" @change="categoryChanged(a)">
          <option value="">不关联</option>
          <option v-if="a.categoryId && !categories.some(c=>c.categoryId===a.categoryId)" :value="a.categoryId">{{ a.categoryId }}</option>
          <option v-for="c in categories" :key="c.categoryId" :value="c.categoryId">{{ c.categoryName }} ({{ c.categoryId }})</option>
        </select></label>
        <label>数据类型<select v-model="a.dataType" :disabled="!!a.categoryId"><option v-for="t in types" :key="t">{{ t }}</option></select></label>
        <label>序列类型<select v-model="a.seriesKind"><option value="CONTINUOUS">连续</option><option value="DISCRETE">离散</option></select></label>
        <label>单位<input v-model="a.unit" /></label>
        <label>采样间隔（毫秒）<input type="number" min="1" v-model.number="a.samplingIntervalMs" required /></label>
        <label>图谱属性名<input v-model.trim="a.graphAttributeName" /></label>
        <button type="button" class="danger" :disabled="attrs.length===1" @click="attrs.splice(i,1)"><Trash2 />移除测点</button>
      </div>
      <button type="button" @click="attrs.push(blank())"><Plus />添加测点</button>
      <h4>标签列</h4>
      <div v-for="(l,i) in labels" :key="i" class="row-edit">
        <label>标签名<input required v-model.trim="l.key" /></label>
        <label>类型<select v-model="l.type"><option v-for="t in types" :key="t">{{ t }}</option></select></label>
        <button type="button" class="danger" @click="labels.splice(i,1)"><Trash2 />移除标签</button>
      </div>
      <button type="button" @click="labels.push({key:'',type:'STRING'})"><Plus />添加标签</button>
      <footer><button type="button" @click="emit('close')">取消</button><button class="primary">保存超级表</button></footer>
    </form>
  </AccessPanel>
</template>
