package com.stark.analyzer.exception;

import com.stark.analyzer.service.StarkHealthService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.HttpMediaTypeNotAcceptableException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.servlet.resource.NoResourceFoundException;
import jakarta.servlet.http.HttpServletRequest;

import java.util.HashMap;
import java.util.Map;

@RestControllerAdvice
@RequiredArgsConstructor
@Slf4j
public class GlobalExceptionHandler {

    private final StarkHealthService starkHealthService;

    @ExceptionHandler(InvalidTickerException.class)
    public ResponseEntity<Map<String, Object>> handleInvalidTickerException(InvalidTickerException ex) {
        log.error("Error de validación: {}", ex.getMessage());
        return buildErrorResponse(HttpStatus.BAD_REQUEST, "Ticker Inválido", ex.getMessage());
    }

    @ExceptionHandler(HttpMediaTypeNotAcceptableException.class)
    public ResponseEntity<Map<String, Object>> handleMediaTypeNotAcceptable(HttpMediaTypeNotAcceptableException ex) {
        log.warn("[STARK] Ignorando Media Type no aceptable (Handshake SSE): {}", ex.getMessage());
        // Retornamos un status pero sin cuerpo complejo que requiera negociación excesiva
        return ResponseEntity.status(HttpStatus.NOT_ACCEPTABLE).build();
    }

    @ExceptionHandler(NoResourceFoundException.class)
    public ResponseEntity<Map<String, Object>> handleNoResourceFoundException(NoResourceFoundException ex) {
        log.error("[STARK-ROUTING] Endpoint o recurso no encontrado: {}", ex.getResourcePath());
        return buildErrorResponse(HttpStatus.NOT_FOUND, "Resource Not Found", "El endpoint solicitado no existe en el sistema Stark.");
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<?> handleGeneralException(Exception ex, HttpServletRequest request) {
        log.error("Error inesperado en el sistema Stark: ", ex);
        starkHealthService.reportError("Spring-MVC", "Unhandled Web Exception: " + ex.getMessage());

        String acceptHeader = request.getHeader("Accept");
        if (acceptHeader != null && acceptHeader.contains(MediaType.TEXT_EVENT_STREAM_VALUE)) {
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                    .contentType(MediaType.TEXT_EVENT_STREAM)
                    .body("data: >> [ERROR_SISTEMA] " + ex.getMessage() + "\n\n");
        }

        return buildErrorResponse(HttpStatus.INTERNAL_SERVER_ERROR, "Internal Server Error", "Ocurrió un error crítico en el backend de Stark Analyzer.");
    }

    private ResponseEntity<Map<String, Object>> buildErrorResponse(HttpStatus status, String error, String message) {
        Map<String, Object> errorResponse = new HashMap<>();
        errorResponse.put("error", error);
        errorResponse.put("message", message);
        errorResponse.put("status", status.value());
        errorResponse.put("timestamp", new java.util.Date());
        
        return ResponseEntity.status(status).body(errorResponse);
    }
}
