package com.campuslab.kafkaadmin.controller;

import com.campuslab.kafkaadmin.service.KafkaAdminException;
import com.campuslab.kafkaadmin.service.KafkaConflictoException;
import com.campuslab.kafkaadmin.service.KafkaOperacionInvalidaException;
import com.campuslab.kafkaadmin.service.KafkaRecursoNoEncontradoException;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.util.Map;
import java.util.stream.Collectors;

@RestControllerAdvice
@Slf4j
public class GlobalExceptionHandler {

    @ExceptionHandler(KafkaAdminException.class)
    public ResponseEntity<Map<String, String>> handleKafkaUnavailable(KafkaAdminException ex) {
        log.error(ex.getMessage(), ex);
        return ResponseEntity.status(HttpStatus.BAD_GATEWAY).body(Map.of("message", ex.getMessage()));
    }

    @ExceptionHandler(KafkaRecursoNoEncontradoException.class)
    public ResponseEntity<Map<String, String>> handleNoEncontrado(KafkaRecursoNoEncontradoException ex) {
        return ResponseEntity.status(HttpStatus.NOT_FOUND).body(Map.of("message", ex.getMessage()));
    }

    @ExceptionHandler(KafkaConflictoException.class)
    public ResponseEntity<Map<String, String>> handleConflicto(KafkaConflictoException ex) {
        return ResponseEntity.status(HttpStatus.CONFLICT).body(Map.of("message", ex.getMessage()));
    }

    @ExceptionHandler(KafkaOperacionInvalidaException.class)
    public ResponseEntity<Map<String, String>> handleInvalida(KafkaOperacionInvalidaException ex) {
        return ResponseEntity.badRequest().body(Map.of("message", ex.getMessage()));
    }

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<Map<String, String>> handleValidacion(MethodArgumentNotValidException ex) {
        String detalle = ex.getBindingResult().getFieldErrors().stream()
                .map(e -> e.getField() + ": " + e.getDefaultMessage())
                .collect(Collectors.joining("; "));
        return ResponseEntity.badRequest().body(Map.of("message", detalle));
    }

    @ExceptionHandler(HttpMessageNotReadableException.class)
    public ResponseEntity<Map<String, String>> handleCuerpoInvalido(HttpMessageNotReadableException ex) {
        return ResponseEntity.badRequest().body(Map.of("message", "Cuerpo de la peticion invalido"));
    }
}
