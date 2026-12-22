import axios from 'axios'
import { currentProjectId } from '../stores/selectedProject'
import { beginConfigurationRequest, endConfigurationRequest } from '../stores/configurationRequest'

// 所有请求走相对路径，开发模式由 vite proxy 转发到 Java 后端（:8080）
const http = axios.create({
  baseURL: '',
  // The service may use four 5s attempts separated by 10/20/40s backoff.
  // Keep the browser timeout above that retry budget to avoid duplicate writes.
  timeout: 100000,
  withCredentials: true,
  // axios 1.19 默认对同源请求自动附加 XSRF-TOKEN Cookie 的原始值并覆盖拦截器设置，
  // 而 Spring Security 7 只接受 /api/auth/csrf 返回的编码令牌，必须显式关闭。
  withXSRFToken: false,
})

// Spring Security 7 使用 XOR(BREACH) 编码的 CSRF 令牌：
// XSRF-TOKEN Cookie 里是原始值，服务端只接受 /api/auth/csrf 返回的编码值，
// 因此不能直接复制 Cookie，必须用登录/初始化时拿到的编码令牌放进请求头。
let csrfToken = null
export function setCsrfToken(token) {
  csrfToken = token || null
}

http.interceptors.request.use((config) => {
  const path = config.url?.split('?')[0]
  if (path?.startsWith('/api/timeseries/') && path !== '/api/timeseries/projects'
      && !path.startsWith('/api/timeseries/cache/')) {
    const projectId = currentProjectId.value
    if (!projectId) throw new Error('请先选择项目')
    if ([config.params?.projectId, config.data?.projectId].some(id => id && id !== projectId)) {
      throw new Error('请求项目与当前项目不一致，请重新选择')
    }
    config.params = { ...config.params, projectId }
    if (config.data && typeof config.data === 'object' && !Array.isArray(config.data)) {
      config.data = { ...config.data, projectId }
    }
  }
  beginConfigurationRequest(config)
  config.withCredentials = true
  if (csrfToken) {
    config.headers = {
      ...config.headers,
      'X-XSRF-TOKEN': csrfToken,
    }
  }
  return config
})

// HTTP 200 也可能是业务失败。
http.interceptors.response.use(
  (response) => {
    endConfigurationRequest(response.config)
    const body = response.data
    if (body?.code !== 0) throw new Error(body?.msg || '请求失败')
    // Keep the existing view model local to the UI.
    return { ...body, success: true, message: body.msg }
  },
  (error) => {
    endConfigurationRequest(error.config)
    if (error.response?.status === 401 && window.location.hash !== '#/login') {
      window.location.hash = '#/login'
    }
    const detail =
      error.response && error.response.data
        ? error.response.data.msg || JSON.stringify(error.response.data)
        : error.message || '网络请求失败'
    return Promise.reject(new Error(detail))
  }
)

export default http
