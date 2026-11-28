package com.campuslab.kafkaadmin.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;

/**
 * Cuerpo de PUT /api/admin/kafka/topics/{name}/partitions. Kafka solo permite
 * aumentar particiones (nunca reducirlas), por eso se pide el total deseado.
 */
public record PartitionIncreaseRequestDTO(
        @Min(1) @Max(100)
        int totalPartitions
) {
}
