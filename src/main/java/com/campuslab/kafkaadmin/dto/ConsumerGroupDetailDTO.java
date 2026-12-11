package com.campuslab.kafkaadmin.dto;

import java.util.List;

/**
 * Detalle de un consumer group: miembros con sus particiones asignadas y,
 * por cada particion, el offset confirmado, el ultimo offset del topico y el
 * lag (mensajes pendientes de procesar).
 */
public record ConsumerGroupDetailDTO(
        String groupId,
        String state,
        String partitionAssignor,
        Integer coordinator,
        List<MemberDTO> members,
        List<PartitionOffsetDTO> offsets,
        long totalLag
) {

    public record MemberDTO(
            String memberId,
            String clientId,
            String host,
            List<String> assignedPartitions
    ) {
    }

    public record PartitionOffsetDTO(
            String topic,
            int partition,
            long committedOffset,
            long endOffset,
            long lag
    ) {
    }
}
