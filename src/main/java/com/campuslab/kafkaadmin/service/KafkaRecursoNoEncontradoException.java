package com.campuslab.kafkaadmin.service;

/** El topico o consumer group pedido no existe en el cluster (404). */
public class KafkaRecursoNoEncontradoException extends RuntimeException {

    public KafkaRecursoNoEncontradoException(String message) {
        super(message);
    }
}
