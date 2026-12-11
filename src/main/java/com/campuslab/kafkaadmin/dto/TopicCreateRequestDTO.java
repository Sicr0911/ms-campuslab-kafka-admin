package com.campuslab.kafkaadmin.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

import java.util.Map;

/**
 * Cuerpo de POST /api/admin/kafka/topics.
 *
 * @param name              nombre del topico (mismas reglas que Kafka: letras, numeros, '.', '_' y '-')
 * @param partitions        numero de particiones (paralelismo maximo de cada consumer group)
 * @param replicationFactor copias de cada particion; no puede superar la cantidad de brokers
 * @param configs           configuraciones del topico, ej. {"retention.ms":"604800000","cleanup.policy":"delete"}
 */
public record TopicCreateRequestDTO(
        @NotBlank
        @Size(max = 249)
        @Pattern(regexp = "[a-zA-Z0-9._-]+", message = "solo letras, numeros, '.', '_' y '-'")
        String name,

        @Min(1) @Max(100)
        int partitions,

        @Min(1) @Max(5)
        short replicationFactor,

        Map<String, String> configs
) {
}
