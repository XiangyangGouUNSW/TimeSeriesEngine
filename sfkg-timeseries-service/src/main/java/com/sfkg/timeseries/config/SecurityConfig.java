package com.sfkg.timeseries.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sfkg.timeseries.auth.PermissionCode;
import com.sfkg.timeseries.auth.AuthenticatedUser;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.web.authentication.AnonymousAuthenticationFilter;
import org.springframework.beans.factory.annotation.Value;
import com.sfkg.timeseries.auth.SessionAuthenticationProvider;
import com.sfkg.timeseries.common.ApiResult;
import java.nio.charset.StandardCharsets;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.security.config.annotation.method.configuration.EnableMethodSecurity;
import org.springframework.security.authentication.AuthenticationManager;
import org.springframework.security.authentication.ProviderManager;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.context.HttpSessionSecurityContextRepository;
import org.springframework.security.web.context.SecurityContextRepository;
import org.springframework.security.web.csrf.CookieCsrfTokenRepository;
import org.springframework.security.web.csrf.CsrfException;
import org.springframework.security.web.csrf.CsrfTokenRequestAttributeHandler;

@Configuration
@EnableMethodSecurity
public class SecurityConfig {

    @Value("${timeseries.auth.login-enabled:true}")
    private boolean loginEnabled = true;

    @Bean
    public PasswordEncoder passwordEncoder() {
        return new BCryptPasswordEncoder();
    }

    @Bean
    public AuthenticationManager authenticationManager(SessionAuthenticationProvider provider) {
        return new ProviderManager(provider);
    }

    @Bean
    public SecurityContextRepository securityContextRepository() {
        return new HttpSessionSecurityContextRepository();
    }

    @Bean
    public SecurityFilterChain securityFilterChain(
            HttpSecurity http,
            SessionAuthenticationProvider authenticationProvider,
            ObjectMapper objectMapper) throws Exception {
        if (!loginEnabled) {
            org.slf4j.LoggerFactory.getLogger(SecurityConfig.class)
                    .warn("Login disabled: all HTTP clients have full permissions. Use only on isolated test networks.");
            // Per request only. Never persist this test principal in a session.
            http.addFilterBefore((request, response, chain) -> {
                var user = new AuthenticatedUser("local-test", "local-test",
                        java.util.Set.of("HISTORY_DATA", "CONFIG_INFO", "TASK_INFO"));
                var context = SecurityContextHolder.createEmptyContext();
                context.setAuthentication(UsernamePasswordAuthenticationToken.authenticated(
                        user, null, user.getAuthorities()));
                SecurityContextHolder.setContext(context);
                chain.doFilter(request, response);
            }, AnonymousAuthenticationFilter.class);
        }
        http
                .authenticationProvider(authenticationProvider)
                .csrf(csrf -> csrf
                        // 使用 plain handler：cookie 中的原始 token 可直接作为
                        // X-XSRF-TOKEN 请求头回传（SPA / curl 场景）。
                        // 默认的 XorCsrfTokenRequestAttributeHandler 会把令牌
                        // 掩码（BREACH 防护），导致 cookie 原始值被拒绝。
                        .csrfTokenRequestHandler(new CsrfTokenRequestAttributeHandler())
                        .csrfTokenRepository(CookieCsrfTokenRepository.withHttpOnlyFalse())
                        .ignoringRequestMatchers("/api/auth/login", "/api/auth/logout")
                        .ignoringRequestMatchers(request -> !loginEnabled))
                .formLogin(AbstractHttpConfigurer::disable)
                .httpBasic(AbstractHttpConfigurer::disable)
                .sessionManagement(session -> session
                        .sessionCreationPolicy(SessionCreationPolicy.IF_REQUIRED))
                .exceptionHandling(exception -> exception
                        .authenticationEntryPoint((request, response, cause) ->
                                writeError(response, objectMapper, 401, "login required"))
                        .accessDeniedHandler((request, response, cause) ->
                                writeError(response, objectMapper, 403,
                                        cause instanceof CsrfException
                                                ? "csrf token invalid"
                                                : "permission denied")))
                .authorizeHttpRequests(auth -> auth
                        .requestMatchers("/api/auth/login", "/api/auth/logout", "/api/auth/csrf")
                            .permitAll()
                        .requestMatchers("/api/timeseries/kafka/ingest")
                            .access(org.springframework.security.authorization.AuthorizationManagers.allOf(
                                org.springframework.security.authorization.AuthorityAuthorizationManager.hasAuthority("HISTORY_DATA"),
                                org.springframework.security.authorization.AuthorityAuthorizationManager.hasAuthority("CONFIG_INFO")))
                        .requestMatchers(org.springframework.http.HttpMethod.GET,
                                "/api/timeseries/overview", "/api/timeseries/devices/*",
                                "/api/timeseries/devices/*/tasks", "/api/timeseries/devices/*/events")
                            .access(org.springframework.security.authorization.AuthorizationManagers.allOf(
                                org.springframework.security.authorization.AuthorityAuthorizationManager.hasAuthority("TASK_INFO"),
                                org.springframework.security.authorization.AuthorityAuthorizationManager.hasAuthority("CONFIG_INFO")))
                        .requestMatchers("/api/timeseries/data/**", "/api/timeseries/statistics/**")
                            .hasAuthority(PermissionCode.HISTORY_DATA.name())
                        .requestMatchers(
                                "/api/timeseries/instances/**",
                                "/api/timeseries/super-tables/**",
                                "/api/timeseries/table-tree",
                                "/api/timeseries/devices/**",
                                "/api/timeseries/kafka/**",
                                "/api/timeseries/semantic/**",
                                "/api/timeseries/window-config/**",
                                "/api/timeseries/derived-series/**",
                                "/api/timeseries/derived-series-templates/**",
                                "/api/timeseries/projects/**",
                                "/api/timeseries/cache/**")
                            .hasAuthority(PermissionCode.CONFIG_INFO.name())
                        .requestMatchers(
                                "/api/timeseries/anomaly-task-templates/**",
                                "/api/timeseries/forecast-task-templates/**",
                                "/api/timeseries/anomaly-tasks/**",
                                "/api/timeseries/forecast-tasks/**",
                                "/api/timeseries/anomaly-results/**",
                                "/api/timeseries/forecast-results/**",
                                "/api/timeseries/events/**",
                                "/api/timeseries/decision/**")
                            .hasAuthority(PermissionCode.TASK_INFO.name())
                        .anyRequest().authenticated());
        return http.build();
    }

    private void writeError(
            jakarta.servlet.http.HttpServletResponse response,
            ObjectMapper objectMapper,
            int status,
            String message) throws java.io.IOException {
        response.setStatus(status);
        response.setCharacterEncoding(StandardCharsets.UTF_8.name());
        response.setContentType("application/json;charset=UTF-8");
        objectMapper.writeValue(response.getWriter(), ApiResult.fail(status == 401 ? ApiResult.UNAUTHORIZED : ApiResult.FORBIDDEN,
                status == 401 ? "请先登录或重新登录" : "无访问权限或请求验证失败"));
    }
}
