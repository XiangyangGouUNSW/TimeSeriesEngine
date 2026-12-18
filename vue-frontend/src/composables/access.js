import { onMounted, onUnmounted, ref } from 'vue'
import http from '../api/http'
import { projectContext } from '../stores/project'
import { toastError, toastSuccess } from './toast'
import '../access.css'

export const keyPath = encodeURIComponent

// Layout remounts the page on project changes. Keep each request bound to that page.
export function useAccess(load) {
  const projectId = projectContext.currentProjectId.value
  const loading = ref(false)
  const error = ref('')
  const abort = new AbortController()
  onUnmounted(() => abort.abort())

  async function request(path, method = 'get', data, params = {}) {
    if (!projectId || projectContext.currentProjectId.value !== projectId) throw Error('当前项目已变更')
    const result = await http({
      url: '/api/timeseries/' + path, method,
      data: data == null ? undefined : { ...data, projectId },
      params: { ...params, projectId },
      meta: { lockPage: method !== 'get' && !path.endsWith('/query') },
      signal: abort.signal,
    })
    if (result?.success === false) throw Error(result.message || '请求失败')
    return result
  }
  async function reload() {
    if (loading.value) return
    loading.value = true
    error.value = ''
    try { await load(request) }
    catch (e) { if (!abort.signal.aborted) error.value = e.message }
    finally { loading.value = false }
  }
  async function run(fn) {
    try { await fn() }
    catch (e) { if (!abort.signal.aborted) toastError(e.message) }
  }
  async function save(path, method, body, msg, after) {
    await run(async () => {
      await request(path, method, body)
      toastSuccess(msg)
      after?.()
      await reload()
    })
  }
  onMounted(reload)
  return { loading, error, request, reload, run, save }
}
