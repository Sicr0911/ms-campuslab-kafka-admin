package com.campuslab.kafkaadmin.controller;

import com.campuslab.kafkaadmin.dto.ClusterInfoDTO;
import com.campuslab.kafkaadmin.dto.ConsumerGroupDetailDTO;
import com.campuslab.kafkaadmin.dto.ConsumerGroupInfoDTO;
import com.campuslab.kafkaadmin.dto.OffsetResetRequestDTO;
import com.campuslab.kafkaadmin.dto.PartitionIncreaseRequestDTO;
import com.campuslab.kafkaadmin.dto.TopicConfigUpdateRequestDTO;
import com.campuslab.kafkaadmin.dto.TopicCreateRequestDTO;
import com.campuslab.kafkaadmin.dto.TopicDetailDTO;
import com.campuslab.kafkaadmin.dto.TopicInfoDTO;
import com.campuslab.kafkaadmin.service.KafkaAdminService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/**
 * API de administracion del cluster Kafka de CampusLab (solo rol ADMIN).
 *
 * <pre>
 * GET    /api/admin/kafka/cluster                               brokers y controller
 * GET    /api/admin/kafka/topics                                lista de topicos
 * GET    /api/admin/kafka/topics/{name}                         particiones, ISR y configuracion
 * POST   /api/admin/kafka/topics                                crear topico (particiones, replicas, configs)
 * PUT    /api/admin/kafka/topics/{name}/configs                 modificar configuraciones (null = volver al default)
 * PUT    /api/admin/kafka/topics/{name}/partitions              aumentar particiones
 * DELETE /api/admin/kafka/topics/{name}                         eliminar topico
 * GET    /api/admin/kafka/consumer-groups                       lista de consumer groups
 * GET    /api/admin/kafka/consumer-groups/{groupId}             miembros, offsets y lag
 * POST   /api/admin/kafka/consumer-groups/{groupId}/reset-offsets  reprocesar (EARLIEST) o saltar (LATEST)
 * DELETE /api/admin/kafka/consumer-groups/{groupId}             eliminar consumer group (debe estar vacio)
 * </pre>
 */
@RestController
@RequestMapping("/api/admin/kafka")
@RequiredArgsConstructor
@PreAuthorize("hasRole('ADMIN')")
public class KafkaAdminController {

    private final KafkaAdminService service;

    @GetMapping("/cluster")
    public ResponseEntity<ClusterInfoDTO> cluster() {
        return ResponseEntity.ok(service.infoCluster());
    }

    // ---------------------------- Topicos ----------------------------

    @GetMapping("/topics")
    public ResponseEntity<List<TopicInfoDTO>> topics() {
        return ResponseEntity.ok(service.listarTopicos());
    }

    @GetMapping("/topics/{name}")
    public ResponseEntity<TopicDetailDTO> topic(@PathVariable String name) {
        return ResponseEntity.ok(service.detalleTopico(name));
    }

    @PostMapping("/topics")
    public ResponseEntity<TopicInfoDTO> crearTopico(@Valid @RequestBody TopicCreateRequestDTO request) {
        return ResponseEntity.status(HttpStatus.CREATED).body(service.crearTopico(request));
    }

    @PutMapping("/topics/{name}/configs")
    public ResponseEntity<TopicDetailDTO> actualizarConfigs(@PathVariable String name,
                                                            @Valid @RequestBody TopicConfigUpdateRequestDTO request) {
        return ResponseEntity.ok(service.actualizarConfiguraciones(name, request.configs()));
    }

    @PutMapping("/topics/{name}/partitions")
    public ResponseEntity<TopicDetailDTO> aumentarParticiones(@PathVariable String name,
                                                              @Valid @RequestBody PartitionIncreaseRequestDTO request) {
        return ResponseEntity.ok(service.aumentarParticiones(name, request.totalPartitions()));
    }

    @DeleteMapping("/topics/{name}")
    public ResponseEntity<Void> eliminarTopico(@PathVariable String name) {
        service.eliminarTopico(name);
        return ResponseEntity.noContent().build();
    }

    // ------------------------- Consumer groups -------------------------

    @GetMapping("/consumer-groups")
    public ResponseEntity<List<ConsumerGroupInfoDTO>> consumerGroups() {
        return ResponseEntity.ok(service.listarConsumerGroups());
    }

    @GetMapping("/consumer-groups/{groupId}")
    public ResponseEntity<ConsumerGroupDetailDTO> consumerGroup(@PathVariable String groupId) {
        return ResponseEntity.ok(service.detalleConsumerGroup(groupId));
    }

    @PostMapping("/consumer-groups/{groupId}/reset-offsets")
    public ResponseEntity<ConsumerGroupDetailDTO> resetOffsets(@PathVariable String groupId,
                                                               @Valid @RequestBody OffsetResetRequestDTO request) {
        return ResponseEntity.ok(service.resetearOffsets(groupId, request));
    }

    @DeleteMapping("/consumer-groups/{groupId}")
    public ResponseEntity<Void> eliminarConsumerGroup(@PathVariable String groupId) {
        service.eliminarConsumerGroup(groupId);
        return ResponseEntity.noContent().build();
    }
}
