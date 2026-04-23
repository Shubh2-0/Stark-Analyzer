package com.stark.analyzer.config;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.web.servlet.config.annotation.AsyncSupportConfigurer;
import org.springframework.web.servlet.config.annotation.CorsRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

import java.util.concurrent.Executor;

/**
 * Institutional CORS Configuration (Patch v42.3)
 * Provides a global security mapping to authorize cross-origin DELETE and OPTIONS requests.
 */
@Configuration
public class WebConfig implements WebMvcConfigurer {

    private final ThreadPoolTaskExecutor starkExecutor;

    public WebConfig(@Qualifier("starkExecutor") Executor starkExecutor) {
        this.starkExecutor = (ThreadPoolTaskExecutor) starkExecutor;
    }

    @Override
    public void configureAsyncSupport(AsyncSupportConfigurer configurer) {
        configurer.setTaskExecutor(starkExecutor);
        configurer.setDefaultTimeout(300000); // 5 minutes for stable SSE streams
    }

    @Override
    public void addCorsMappings(CorsRegistry registry) {
        registry.addMapping("/**")
                .allowedOriginPatterns("*") // CRITICAL: Must be OriginPatterns, NEVER allowedOrigins("*")
                .allowedMethods("GET", "POST", "PUT", "DELETE", "OPTIONS")
                .allowedHeaders("*")
                .allowCredentials(true);
    }
}
