package com.campuslab.kafkaadmin.service;

/**
 * La operacion choca con el estado actual del cluster (409): el topico ya
 * existe, o el consumer group tiene consumidores activos.
 */
public class KafkaConflictoException extends RuntimeException {

    public KafkaConflictoException(String message) {
        super(message);
    }
}
