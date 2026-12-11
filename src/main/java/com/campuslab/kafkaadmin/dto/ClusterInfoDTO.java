package com.campuslab.kafkaadmin.dto;

import java.util.List;

/** Brokers que componen el cluster y cual de ellos es el controller. */
public record ClusterInfoDTO(
        String clusterId,
        Integer controllerId,
        List<BrokerDTO> brokers
) {

    public record BrokerDTO(
            int id,
            String host,
            int port,
            String rack
    ) {
    }
}
