package com.retail.oms.infrastructure.web;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.web.servlet.HandlerExceptionResolver;

@Configuration(proxyBeanMethods = false)
class SecurityConfiguration {

    /** JWT bearer tokens; writing and cancelling need their own scopes. */
    @Bean
    @Profile("!local")
    SecurityFilterChain apiSecurity(HttpSecurity http,
                                    @Qualifier("handlerExceptionResolver") HandlerExceptionResolver problems) {
        return stateless(http)
                .authorizeHttpRequests(a -> a
                        .requestMatchers("/actuator/health/**").permitAll()
                        .requestMatchers(HttpMethod.POST, "/api/v1/reservations").hasAuthority("SCOPE_reservations:write")
                        .requestMatchers(HttpMethod.POST, "/api/v1/reservations/*/cancel")
                        .hasAuthority("SCOPE_reservations:cancel")
                        .requestMatchers(HttpMethod.POST, "/actuator/deadletters/**").hasAuthority("SCOPE_oms:replay")
                        .requestMatchers("/actuator/**").hasAuthority("SCOPE_oms:operate")
                        .anyRequest().authenticated())
                .oauth2ResourceServer(o -> o.jwt(j -> { })
                        .authenticationEntryPoint((request, response, e) -> {
                            response.setHeader(HttpHeaders.WWW_AUTHENTICATE, "Bearer");
                            problems.resolveException(request, response, null, e);
                        })
                        .accessDeniedHandler((request, response, e) ->
                                problems.resolveException(request, response, null, e)))
                .build();
    }

    /** Development only: the "local" profile runs without an identity provider. */
    @Bean
    @Profile("local")
    SecurityFilterChain openSecurity(HttpSecurity http) {
        return stateless(http).authorizeHttpRequests(a -> a.anyRequest().permitAll()).build();
    }

    private static HttpSecurity stateless(HttpSecurity http) {
        return http.csrf(AbstractHttpConfigurer::disable)
                .sessionManagement(s -> s.sessionCreationPolicy(SessionCreationPolicy.STATELESS));
    }
}
