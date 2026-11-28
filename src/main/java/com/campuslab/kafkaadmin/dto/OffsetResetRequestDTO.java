package com.campuslab.kafkaadmin.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

/**
 * Cuerpo de POST /api/admin/kafka/consumer-groups/{groupId}/reset-offsets.
 * EARLIEST reprocesa todo lo retenido en el topico (ej. reconstruir los KPIs
 * de report); LATEST salta lo pendiente. Kafka exige que el grupo no tenga
 * consumidores activos para mover sus offsets.
 */
public record OffsetResetRequestDTO(
        @NotBlank
        String topic,

        @NotNull
        Strategy strategy
) {

    public enum Strategy {
        EARLIEST,
        LATEST
    }
}
