<script setup>
import RefInput from './RefInput.vue'

// 约束项（terms）编辑器：逐项配置 变量名 / 映射目标 / 系数 / 采样偏移。
// 实例级 / 类别级由外层（整个 ruleSet）统一选择，通过 level 传入。
const props = defineProps({
  modelValue: { type: Array, default: () => [] },
  options: { type: Array, default: () => [] }, // 实例选项
  categoryOptions: { type: Array, default: () => [] }, // 类别选项
  level: { type: String, default: 'sequence' }, // sequence=实例级 | category=类别级
})
const emit = defineEmits(['update:modelValue'])

function addTerm() {
  emit('update:modelValue', [
    ...(props.modelValue || []),
    { variable: '', mappingType: props.level, mappingId: '', coefficient: 1.0, sampleOffset: 0, aggregation: 'SAMPLE' },
  ])
}

function remove(i) {
  const next = [...(props.modelValue || [])]
  next.splice(i, 1)
  emit('update:modelValue', next)
}

function setField(i, key, value) {
  const next = (props.modelValue || []).map((t) => ({ ...t }))
  next[i] = { ...next[i], [key]: value }
  if (key === 'aggregation' && value !== 'SAMPLE') next[i].sampleOffset = 0
  emit('update:modelValue', next)
}
</script>

<template>
  <div class="terms-editor">
    <div v-if="modelValue.length" class="term-head">
      <span class="t-var">变量名</span>
      <span class="t-seq">映射ID（{{ level === 'category' ? '类别' : '实例' }}）</span>
      <span class="t-coef">系数</span>
      <span class="t-offset">偏移 / 窗口(ms)</span>
      <span class="t-agg">聚合方式</span>
      <span class="t-del-slot"></span>
    </div>

    <div v-for="(t, i) in modelValue" :key="i" class="term-row">
      <input
        class="t-var"
        type="text"
        :value="t.variable"
        placeholder="如 x"
        @input="setField(i, 'variable', $event.target.value)"
      />
      <div class="t-seq">
        <RefInput
          :field="{
            name: 'mappingId',
            placeholder: level === 'category' ? '按子串匹配选择已有类别' : '按子串匹配选择已有实例',
          }"
          :options="level === 'category' ? categoryOptions : options"
          :model-value="t.mappingId || ''"
          @update:model-value="(v) => setField(i, 'mappingId', v)"
        />
      </div>
      <input
        class="t-coef"
        type="number"
        step="any"
        :value="t.coefficient"
        placeholder="如 1"
        @input="setField(i, 'coefficient', $event.target.value === '' ? undefined : Number($event.target.value))"
      />
      <input
        v-if="t.aggregation && t.aggregation !== 'SAMPLE'"
        class="t-offset" type="number" min="0" step="1" placeholder="整个窗口"
        title="窗口毫秒数，空或 0 使用整个热窗口"
        :value="t.windowMs"
        @input="setField(i, 'windowMs', $event.target.value === '' ? undefined : Number($event.target.value))"
      />
      <input
        v-else
        class="t-offset"
        type="number"
        min="0" step="1"
        :value="t.sampleOffset"
        placeholder="可选"
        @input="setField(i, 'sampleOffset', $event.target.value === '' ? undefined : Number($event.target.value))"
      />
      <select
        class="t-agg"
        :value="t.aggregation || 'SAMPLE'"
        title="窗口内取值的聚合方式"
        @change="setField(i, 'aggregation', $event.target.value)"
      >
        <option value="SAMPLE">SAMPLE（逐点）</option>
        <option value="LATEST">最新值</option>
        <option value="COUNT">样本数</option>
        <option value="RATE">变化率（每秒）</option>
        <option value="AVERAGE">AVERAGE（均值）</option>
        <option value="MAXIMUM">MAXIMUM（最大）</option>
        <option value="MINIMUM">MINIMUM（最小）</option>
      </select>
      <button type="button" class="t-del" @click="remove(i)">删除</button>
    </div>

    <button type="button" class="t-add" @click="addTerm">＋ 添加约束项</button>
  </div>
</template>
