package com.sfkg.timeseries.controller;

import com.sfkg.timeseries.auth.AuthenticatedUser;
import com.sfkg.timeseries.auth.ExternalAuthenticationDetails;
import com.sfkg.timeseries.auth.LoginRequest;
import com.sfkg.timeseries.auth.LoginResponse;
import com.sfkg.timeseries.common.ApiResult;
import java.util.Map;
import java.util.Set;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.authentication.AbstractAuthenticationToken;
import org.springframework.security.authentication.AuthenticationManager;
import org.springframework.security.authentication.AuthenticationServiceException;
import org.springframework.security.authentication.CredentialsExpiredException;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.AuthenticationException;
import org.springframework.security.core.context.SecurityContext;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.web.csrf.CsrfToken;
import org.springframework.security.web.context.SecurityContextRepository;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import jakarta.servlet.http.Cookie;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

@RestController
@RequestMapping("/api/auth")
public class AuthController {

    private static final String EXTERNAL_USER_TOKEN_SESSION_ATTRIBUTE =
            "SFKG_EXTERNAL_USER_TOKEN";

    private final AuthenticationManager authenticationManager;
    private final SecurityContextRepository securityContextRepository;
    private final boolean loginEnabled;

    public AuthController(
            AuthenticationManager authenticationManager,
            SecurityContextRepository securityContextRepository,
            @Value("${timeseries.auth.login-enabled:true}") boolean loginEnabled) {
        this.authenticationManager = authenticationManager;
        this.securityContextRepository = securityContextRepository;
        this.loginEnabled = loginEnabled;
    }

    @PostMapping("/login")
    public ResponseEntity<ApiResult<LoginResponse>> login(
            @RequestBody(required = false) LoginRequest request,
            HttpServletRequest httpRequest,
            HttpServletResponse httpResponse) {
        if (!loginEnabled) {
            LoginResponse data = new LoginResponse(
                    "local-test",
                    "local-test",
                    Set.of("HISTORY_DATA", "CONFIG_INFO", "TASK_INFO"),
                    false);
            return ResponseEntity.ok(ApiResult.success("login success", data));
        }
        if (request == null
                || request.getUsername() == null
                || request.getUsername().isBlank()
                || request.getPassword() == null
                || request.getPassword().isBlank()) {
            return ResponseEntity.status(HttpStatus.UNAUTHORIZED)
                    .body(ApiResult.fail("username and password are required"));
        }

        try {
            Authentication authentication = authenticationManager.authenticate(
                    new UsernamePasswordAuthenticationToken(
                            request.getUsername(), request.getPassword()));
            var session = httpRequest.getSession(true);
            httpRequest.changeSessionId();
            if (authentication.getDetails() instanceof ExternalAuthenticationDetails details) {
                session.setAttribute(EXTERNAL_USER_TOKEN_SESSION_ATTRIBUTE, details.token());
                if (authentication instanceof AbstractAuthenticationToken authenticationToken) {
                    authenticationToken.setDetails(null);
                }
            }

            SecurityContext context = SecurityContextHolder.createEmptyContext();
            context.setAuthentication(authentication);
            SecurityContextHolder.setContext(context);
            securityContextRepository.saveContext(context, httpRequest, httpResponse);

            AuthenticatedUser user = (AuthenticatedUser) authentication.getPrincipal();
            LoginResponse data = new LoginResponse(
                    user.getUserId(), user.getUsername(), user.getPermissions(), loginEnabled);
            return ResponseEntity.ok(ApiResult.success("login success", data));
        } catch (CredentialsExpiredException exception) {
            return ResponseEntity.status(HttpStatus.UNAUTHORIZED)
                    .body(ApiResult.fail("authentication token invalid, please login again"));
        } catch (AuthenticationServiceException exception) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body(ApiResult.fail("authentication service unavailable"));
        } catch (AuthenticationException exception) {
            return ResponseEntity.status(HttpStatus.UNAUTHORIZED)
                    .body(ApiResult.fail("username or password is incorrect"));
        }
    }

    @GetMapping("/me")
    public ApiResult<LoginResponse> currentUser(@AuthenticationPrincipal AuthenticatedUser user) {
        return ApiResult.success("current user query success",
                new LoginResponse(user.getUserId(), user.getUsername(), user.getPermissions(), loginEnabled));
    }

    @GetMapping("/csrf")
    public ApiResult<Map<String, String>> csrf(CsrfToken token) {
        return ApiResult.success("csrf token query success", Map.of(
                "headerName", token.getHeaderName(),
                "parameterName", token.getParameterName(),
                "token", token.getToken()));
    }

    @PostMapping("/logout")
    public ApiResult<Void> logout(HttpServletRequest request, HttpServletResponse response) {
        var session = request.getSession(false);
        if (session != null) {
            session.invalidate();
        }
        SecurityContextHolder.clearContext();
        Cookie cookie = new Cookie("JSESSIONID", "");
        cookie.setMaxAge(0);
        cookie.setPath("/");
        response.addCookie(cookie);
        return ApiResult.successMessage("logout success");
    }
}
