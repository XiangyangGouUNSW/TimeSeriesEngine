<script setup>
import { ref } from 'vue'
import RefInput from './RefInput.vue'
import TermsEditor from './TermsEditor.vue'

const props = defineProps({
  field: { type: Object, required: true },
  modelValue: { type: [String, Number, Boolean, Array, Object], default: '' },
  options: { type: Array, default: () => [] },
  categoryOptions: { type: Array, default: () => [] },
})
const emit = defineEmits(['update:modelValue'])

// terms 的映射目标级别（实例级 / 类别级），由当前表单统一控制
const termLevel = ref('sequence')

const jsonPlaceholder = 'JSON 对象，例如 {"a": 1}'

function onInput(e) {
  emit('update:modelValue', e.target.value)
}
</script>

<template>
  <div v-if="!field.hidden" class="field" :class="{ full: field.full }">
    <label>{{ field.label }}<span v-if="field.unit" class="unit">（{{ field.unit }}）</span><span v-if="field.required" class="req">*</span></label>

    <select
      v-if="field.type === 'select'"
      :value="modelValue"
      @change="onInput"
    >
      <option value=""></option>
      <option v-if="field.name === 'modelKey' && modelValue && !field.options.includes(modelValue)"
              :value="modelValue">{{ modelValue }}</option>
      <option v-for="o in field.options" :key="typeof o === 'object' ? o.value : o" :value="typeof o === 'object' ? o.value : o">
        {{ typeof o === 'object' ? o.label : o }}
      </option>
    </select>

    <RefInput
      v-else-if="field.type === 'ref' || field.type === 'refs'"
      :field="field"
      :options="options"
      :multiple="field.type === 'refs'"
      :model-value="modelValue"
      @update:model-value="(v) => $emit('update:modelValue', v)"
    />

    <div v-else-if="field.type === 'terms'">
      <div class="terms-level-inline" style="display: flex; gap: 8px; align-items: center; margin-bottom: 8px">
        <span style="color: #9aa5b1; font-size: 12px">约束级别</span>
        <select v-model="termLevel" style="width: auto">
          <option value="sequence">实例级</option>
          <option value="category">类别级</option>
        </select>
      </div>
      <TermsEditor
        :options="options"
        :category-options="categoryOptions"
        :level="termLevel"
        :model-value="modelValue"
        @update:model-value="(v) => $emit('update:modelValue', v)"
      />
    </div>

    <input
      v-else-if="field.type === 'number'"
      type="number"
      :value="modelValue"
      :placeholder="field.placeholder"
      :readonly="field.readonly"
      @input="onInput"
    />

    <input
      v-else-if="field.type === 'datetime'"
      type="datetime-local" step="0.001"
      :value="modelValue"
      @input="onInput"
    />

    <textarea
      v-else-if="field.type === 'json'"
      :value="modelValue"
      rows="5"
      :placeholder="field.placeholder || jsonPlaceholder"
      @input="onInput"
    ></textarea>

    <textarea
      v-else-if="field.type === 'textarea'"
      :value="modelValue"
      rows="3"
      :placeholder="field.placeholder"
      :readonly="field.readonly"
      @input="onInput"
    ></textarea>

    <input
      v-else
      type="text"
      :value="modelValue"
      :placeholder="field.placeholder"
      :readonly="field.readonly"
      @input="onInput"
    />

    <small v-if="field.hint">{{ field.hint }}</small>
  </div>
</template>
