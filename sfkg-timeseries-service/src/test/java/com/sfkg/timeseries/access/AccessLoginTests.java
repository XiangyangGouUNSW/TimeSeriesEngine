package com.sfkg.timeseries.access;

import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sfkg.timeseries.auth.SessionAuthenticationProvider;
import com.sfkg.timeseries.config.SecurityConfig;
import com.sfkg.timeseries.controller.AuthController;
import jakarta.servlet.Filter;
import org.junit.jupiter.api.*;
import org.springframework.context.annotation.*;
import org.springframework.mock.web.MockServletContext;
import org.springframework.security.config.annotation.web.configuration.EnableWebSecurity;
import org.springframework.test.context.support.TestPropertySourceUtils;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.support.AnnotationConfigWebApplicationContext;
import org.springframework.web.servlet.config.annotation.EnableWebMvc;

class AccessLoginTests {
    @Configuration
    @EnableWebSecurity
    @EnableWebMvc
    @Import({SecurityConfig.class,AuthController.class,AccessController.class})
    static class Config {
        @Bean ObjectMapper mapper() { return new ObjectMapper(); }
        @Bean AccessCatalog catalog() { return mock(AccessCatalog.class); }
        @Bean DeviceCascade cascade() { return mock(DeviceCascade.class); }
        @Bean DeviceQueries queries() { return mock(DeviceQueries.class); }
        @Bean KafkaIngestService ingest() { return mock(KafkaIngestService.class); }
        @Bean SessionAuthenticationProvider provider() { return mock(SessionAuthenticationProvider.class); }
    }
    private final AnnotationConfigWebApplicationContext context = new AnnotationConfigWebApplicationContext();
    private MockMvc start(boolean login) {
        context.setServletContext(new MockServletContext());
        if (!login) TestPropertySourceUtils.addInlinedPropertiesToEnvironment(context,"timeseries.auth.login-enabled=false");
        context.register(Config.class);
        context.refresh();
        return MockMvcBuilders.webAppContextSetup(context)
                .addFilters(context.getBean("springSecurityFilterChain",Filter.class)).build();
    }
    @AfterEach void close() { context.close(); }

    @Test void protectedByDefault() throws Exception {
        var mvc = start(true);
        mvc.perform(get("/api/timeseries/kafka/tasks").header("Authorization","Bearer ignored")).andExpect(status().isUnauthorized());
        mvc.perform(post("/api/timeseries/kafka/task/validate")).andExpect(status().isForbidden());
    }
    @Test void javaSessionAndCsrfProtectCatalog() throws Exception {
        var mvc = start(true);
        var provider = context.getBean(SessionAuthenticationProvider.class);
        var user = new com.sfkg.timeseries.auth.AuthenticatedUser("u","tester",java.util.Set.of("CONFIG_INFO"));
        when(provider.supports(any())).thenReturn(true);
        when(provider.authenticate(any())).thenReturn(
                org.springframework.security.authentication.UsernamePasswordAuthenticationToken.authenticated(
                        user,null,user.getAuthorities()));
        var session = (org.springframework.mock.web.MockHttpSession) mvc.perform(post("/api/auth/login")
                .contentType("application/json").content("""
                    {"username":"tester","password":"test"}
                    """)).andExpect(status().isOk()).andReturn().getRequest().getSession(false);
        mvc.perform(get("/api/timeseries/kafka/tasks").session(session)).andExpect(status().isOk());
        mvc.perform(get("/api/timeseries/overview").session(session)).andExpect(status().isForbidden());
        mvc.perform(get("/api/timeseries/forecast-task-templates").session(session)).andExpect(status().isForbidden());
        mvc.perform(get("/api/timeseries/anomaly-task-templates").session(session)).andExpect(status().isForbidden());
        var cookie = mvc.perform(get("/api/auth/csrf").session(session)).andReturn().getResponse().getCookie("XSRF-TOKEN");
        var path = "/api/timeseries/kafka/task/validate";
        mvc.perform(post(path).session(session)).andExpect(status().isForbidden());
        mvc.perform(post(path).session(session).cookie(cookie).header("X-XSRF-TOKEN",cookie.getValue())
                .contentType("application/json").content("""
                    {"brokers":["localhost:9092"],"groupId":"g","topic":"t",
                     "securityProtocol":"SASL_SSL","saslMechanism":"SCRAM-SHA-256"}
                    """)).andExpect(status().isOk());
    }
    @Test void localTestMode() throws Exception {
        var mvc = start(false);
        mvc.perform(get("/api/auth/me")).andExpect(status().isOk())
                .andExpect(jsonPath("$.data.username").value("local-test"))
                .andExpect(jsonPath("$.data.loginEnabled").value(false));
        mvc.perform(post("/api/auth/login").contentType("application/json")
                .content("""
                    {"username":"wrong","password":"wrong"}
                    """)).andExpect(status().isOk())
                .andExpect(jsonPath("$.data.username").value("local-test"))
                .andExpect(jsonPath("$.data.loginEnabled").value(false));
        mvc.perform(get("/api/auth/csrf")).andExpect(status().isOk());
        mvc.perform(get("/api/timeseries/kafka/tasks")).andExpect(status().isOk());
        mvc.perform(post("/api/timeseries/kafka/task/validate").contentType("application/json")
                .content("""
                    {"brokers":["localhost:9092"],"groupId":"g","topic":"t",
                     "securityProtocol":"SASL_SSL","saslMechanism":"SCRAM-SHA-256"}
                    """)).andExpect(status().isOk()).andExpect(jsonPath("$.data.valid").value(true));
    }
}
