package com.campuslab.kafkaadmin.dto;

import jakarta.validation.constraints.NotEmpty;

import java.util.Map;

/**
 * Cuerpo de PUT /api/admin/kafka/topics/{name}/configs.
 *
 * Cada entrada se aplica con incrementalAlterConfigs: un valor no nulo
 * establece la configuracion (SET) y un valor null la quita del topico para
 * que vuelva a heredar el valor por defecto del broker (DELETE). Las
 * configuraciones no mencionadas no se tocan.
 */
public record TopicConfigUpdateRequestDTO(
        @NotEmpty
        Map<String, String> configs
) {
}
