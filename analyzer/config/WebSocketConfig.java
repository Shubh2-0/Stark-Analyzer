package com.stark.analyzer.config;

import org.springframework.context.annotation.Configuration;
import org.springframework.messaging.simp.config.MessageBrokerRegistry;
import org.springframework.web.socket.config.annotation.EnableWebSocketMessageBroker;
import org.springframework.web.socket.config.annotation.StompEndpointRegistry;
import org.springframework.web.socket.config.annotation.WebSocketMessageBrokerConfigurer;

/**
 * STARK WebSocket Configuration (v41.0)
 * Enables real-time telemetry streaming via STOMP and SockJS fallback.
 */
@Configuration
@EnableWebSocketMessageBroker
public class WebSocketConfig implements WebSocketMessageBrokerConfigurer {

    @Override
    public void configureMessageBroker(MessageBrokerRegistry config) {
        // Enlaza el broker para los canales de salida
        config.enableSimpleBroker("/topic");
        // Prefijo para los mensajes enviados desde el cliente al servidor (si fuera necesario)
        config.setApplicationDestinationPrefixes("/app");
    }

    @Override
    public void registerStompEndpoints(StompEndpointRegistry registry) {
        // Endpoint principal para la conexión del frontend
        registry.addEndpoint("/stark-websocket")
                .setAllowedOriginPatterns("*") // CRITICAL: Must be OriginPatterns
                .withSockJS();
    }
}
