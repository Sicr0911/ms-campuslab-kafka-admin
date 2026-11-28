package com.campuslab.kafkaadmin.service;

/**
 * Kafka no respondio o fallo por un motivo de infraestructura (broker caido,
 * timeout). Se traduce a 502 Bad Gateway.
 */
public class KafkaAdminException extends RuntimeException {

    public KafkaAdminException(String message, Throwable cause) {
        super(message, cause);
    }
}
