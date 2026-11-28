package com.campuslab.kafkaadmin.dto;

import java.util.List;

/**
 * Detalle de un topico: particiones (lider, replicas, ISR) y su
 * configuracion efectiva.
 */
public record TopicDetailDTO(
        String name,
        boolean internal,
        int partitionCount,
        int replicationFactor,
        List<PartitionInfoDTO> partitions,
        List<ConfigEntryDTO> configs
) {

    public record PartitionInfoDTO(
            int partition,
            Integer leader,
            List<Integer> replicas,
            List<Integer> isr
    ) {
    }

    /**
     * @param isDefault true si el topico hereda el valor por defecto del broker
     *                  (no fue configurado explicitamente)
     */
    public record ConfigEntryDTO(
            String name,
            String value,
            String source,
            boolean isDefault,
            boolean readOnly
    ) {
    }
}
