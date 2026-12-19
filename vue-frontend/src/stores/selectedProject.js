import { ref } from 'vue'

export const STORAGE_KEY = 'timeseries.currentProjectId'
export const currentProjectId = ref(localStorage.getItem(STORAGE_KEY) || '')
