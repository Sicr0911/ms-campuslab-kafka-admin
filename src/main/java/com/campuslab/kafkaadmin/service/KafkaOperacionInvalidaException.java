package com.campuslab.kafkaadmin.service;

/**
 * Peticion rechazada por invalida (400): topico interno, factor de
 * replicacion mayor que la cantidad de brokers, configuracion desconocida,
 * reducir particiones, etc.
 */
public class KafkaOperacionInvalidaException extends RuntimeException {

    public KafkaOperacionInvalidaException(String message) {
        super(message);
    }
}
