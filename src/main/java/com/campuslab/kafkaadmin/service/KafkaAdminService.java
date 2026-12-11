package com.campuslab.kafkaadmin.service;

import com.campuslab.kafkaadmin.dto.ClusterInfoDTO;
import com.campuslab.kafkaadmin.dto.ConsumerGroupDetailDTO;
import com.campuslab.kafkaadmin.dto.ConsumerGroupInfoDTO;
import com.campuslab.kafkaadmin.dto.OffsetResetRequestDTO;
import com.campuslab.kafkaadmin.dto.TopicCreateRequestDTO;
import com.campuslab.kafkaadmin.dto.TopicDetailDTO;
import com.campuslab.kafkaadmin.dto.TopicInfoDTO;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.ConsumerGroupListing;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.admin.TopicListing;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.ConsumerGroupState;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.GroupNotEmptyException;
import org.apache.kafka.common.errors.InvalidConfigurationException;
import org.apache.kafka.common.errors.InvalidPartitionsException;
import org.apache.kafka.common.errors.InvalidReplicationFactorException;
import org.apache.kafka.common.errors.InvalidRequestException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.PolicyViolationException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.springframework.stereotype.Service;

import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

/**
 * Capa de gestion del cluster Kafka de CampusLab sobre el AdminClient:
 * <ul>
 *   <li>Topicos: listar, describir (particiones, lider, ISR, configuracion),
 *       crear con particiones/replicas/configs, modificar configuraciones
 *       (retention.ms, cleanup.policy, min.insync.replicas...), aumentar
 *       particiones y eliminar.</li>
 *   <li>Consumer groups: listar, inspeccionar miembros, offsets y lag,
 *       resetear offsets (reprocesar) y eliminar.</li>
 *   <li>Cluster: brokers y controller.</li>
 * </ul>
 * Los topicos internos de Kafka (prefijo "__", ej. __consumer_offsets) no se
 * pueden crear, modificar ni eliminar desde aqui.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class KafkaAdminService {

    private static final int TIMEOUT_SEGUNDOS = 10;
    private static final String PREFIJO_INTERNO = "__";

    private final AdminClient adminClient;

    // ------------------------------------------------------------------
    // Topicos
    // ------------------------------------------------------------------

    public List<TopicInfoDTO> listarTopicos() {
        String operacion = "listar los topicos de Kafka";
        List<TopicListing> listados = List.copyOf(esperar(adminClient.listTopics().listings(), operacion));

        Map<String, TopicDescription> descripciones = esperar(adminClient
                .describeTopics(listados.stream().map(TopicListing::name).toList())
                .allTopicNames(), operacion);

        return listados.stream()
                .map(listing -> {
                    TopicDescription desc = descripciones.get(listing.name());
                    return new TopicInfoDTO(listing.name(), desc.partitions().size(),
                            factorDeReplicacion(desc), listing.isInternal());
                })
                .sorted(Comparator.comparing(TopicInfoDTO::name))
                .toList();
    }

    public TopicDetailDTO detalleTopico(String nombre) {
        String operacion = "describir el topico " + nombre;
        TopicDescription desc = esperar(adminClient.describeTopics(List.of(nombre)).allTopicNames(), operacion)
                .get(nombre);

        ConfigResource recurso = new ConfigResource(ConfigResource.Type.TOPIC, nombre);
        Config config = esperar(adminClient.describeConfigs(List.of(recurso)).all(), operacion).get(recurso);

        List<TopicDetailDTO.PartitionInfoDTO> particiones = desc.partitions().stream()
                .map(p -> new TopicDetailDTO.PartitionInfoDTO(
                        p.partition(),
                        p.leader() != null ? p.leader().id() : null,
                        p.replicas().stream().map(Node::id).toList(),
                        p.isr().stream().map(Node::id).toList()))
                .toList();

        List<TopicDetailDTO.ConfigEntryDTO> configs = config == null ? List.of() : config.entries().stream()
                .filter(e -> !e.isSensitive())
                .map(e -> new TopicDetailDTO.ConfigEntryDTO(
                        e.name(),
                        e.value(),
                        e.source().name(),
                        e.source() == ConfigEntry.ConfigSource.DEFAULT_CONFIG,
                        e.isReadOnly()))
                .sorted(Comparator.comparing(TopicDetailDTO.ConfigEntryDTO::name))
                .toList();

        return new TopicDetailDTO(desc.name(), desc.isInternal(), particiones.size(),
                factorDeReplicacion(desc), particiones, configs);
    }

    public TopicInfoDTO crearTopico(TopicCreateRequestDTO request) {
        validarNoInterno(request.name());

        NewTopic nuevo = new NewTopic(request.name(), request.partitions(), request.replicationFactor());
        if (request.configs() != null && !request.configs().isEmpty()) {
            nuevo.configs(request.configs());
        }

        esperar(adminClient.createTopics(List.of(nuevo)).all(), "crear el topico " + request.name());
        log.info("Topico {} creado (particiones={}, replicas={}, configs={})", request.name(),
                request.partitions(), request.replicationFactor(), request.configs());
        return new TopicInfoDTO(request.name(), request.partitions(), request.replicationFactor(), false);
    }

    /**
     * Aplica los cambios con incrementalAlterConfigs: valor no nulo = SET,
     * valor null = DELETE (vuelve al default del broker). Lo no mencionado no
     * se modifica.
     */
    public TopicDetailDTO actualizarConfiguraciones(String nombre, Map<String, String> cambios) {
        validarNoInterno(nombre);

        ConfigResource recurso = new ConfigResource(ConfigResource.Type.TOPIC, nombre);
        List<AlterConfigOp> operaciones = cambios.entrySet().stream()
                .map(e -> e.getValue() == null
                        ? new AlterConfigOp(new ConfigEntry(e.getKey(), null), AlterConfigOp.OpType.DELETE)
                        : new AlterConfigOp(new ConfigEntry(e.getKey(), e.getValue()), AlterConfigOp.OpType.SET))
                .toList();

        esperar(adminClient.incrementalAlterConfigs(Map.of(recurso, operaciones)).all(),
                "modificar la configuracion del topico " + nombre);
        log.info("Configuracion del topico {} modificada: {}", nombre, cambios);
        return detalleTopico(nombre);
    }

    public TopicDetailDTO aumentarParticiones(String nombre, int totalParticiones) {
        validarNoInterno(nombre);
        esperar(adminClient.createPartitions(Map.of(nombre, NewPartitions.increaseTo(totalParticiones))).all(),
                "aumentar las particiones del topico " + nombre);
        log.info("Topico {} ampliado a {} particiones", nombre, totalParticiones);
        return detalleTopico(nombre);
    }

    public void eliminarTopico(String nombre) {
        validarNoInterno(nombre);
        esperar(adminClient.deleteTopics(List.of(nombre)).all(), "eliminar el topico " + nombre);
        log.warn("Topico {} eliminado", nombre);
    }

    // ------------------------------------------------------------------
    // Consumer groups
    // ------------------------------------------------------------------

    public List<ConsumerGroupInfoDTO> listarConsumerGroups() {
        String operacion = "listar los consumer groups de Kafka";
        List<ConsumerGroupListing> listados = List.copyOf(
                esperar(adminClient.listConsumerGroups().valid(), operacion));

        Map<String, ConsumerGroupDescription> descripciones = esperar(adminClient
                .describeConsumerGroups(listados.stream().map(ConsumerGroupListing::groupId).toList())
                .all(), operacion);

        return listados.stream()
                .map(listing -> {
                    ConsumerGroupDescription desc = descripciones.get(listing.groupId());
                    return new ConsumerGroupInfoDTO(
                            listing.groupId(),
                            desc.state().toString(),
                            desc.members().size());
                })
                .sorted(Comparator.comparing(ConsumerGroupInfoDTO::groupId))
                .toList();
    }

    public ConsumerGroupDetailDTO detalleConsumerGroup(String groupId) {
        String operacion = "describir el consumer group " + groupId;
        ConsumerGroupDescription desc = describirGrupo(groupId, operacion);
        if (desc.state() == ConsumerGroupState.DEAD) {
            throw new KafkaRecursoNoEncontradoException("No existe el consumer group " + groupId);
        }

        Map<TopicPartition, OffsetAndMetadata> confirmados = new HashMap<>(esperar(
                adminClient.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata(), operacion));
        confirmados.values().removeIf(Objects::isNull);

        Map<TopicPartition, ListOffsetsResultInfo> finales = confirmados.isEmpty()
                ? Map.of()
                : esperar(adminClient.listOffsets(confirmados.keySet().stream()
                        .collect(Collectors.toMap(tp -> tp, tp -> OffsetSpec.latest()))).all(), operacion);

        List<ConsumerGroupDetailDTO.PartitionOffsetDTO> offsets = confirmados.entrySet().stream()
                .map(e -> {
                    long confirmado = e.getValue().offset();
                    ListOffsetsResultInfo fin = finales.get(e.getKey());
                    long ultimo = fin != null ? fin.offset() : confirmado;
                    return new ConsumerGroupDetailDTO.PartitionOffsetDTO(
                            e.getKey().topic(), e.getKey().partition(), confirmado, ultimo,
                            Math.max(0, ultimo - confirmado));
                })
                .sorted(Comparator.comparing(ConsumerGroupDetailDTO.PartitionOffsetDTO::topic)
                        .thenComparingInt(ConsumerGroupDetailDTO.PartitionOffsetDTO::partition))
                .toList();

        List<ConsumerGroupDetailDTO.MemberDTO> miembros = desc.members().stream()
                .map(m -> new ConsumerGroupDetailDTO.MemberDTO(
                        m.consumerId(),
                        m.clientId(),
                        m.host(),
                        m.assignment().topicPartitions().stream()
                                .map(TopicPartition::toString)
                                .sorted()
                                .toList()))
                .toList();

        long lagTotal = offsets.stream().mapToLong(ConsumerGroupDetailDTO.PartitionOffsetDTO::lag).sum();

        return new ConsumerGroupDetailDTO(
                desc.groupId(),
                desc.state().toString(),
                desc.partitionAssignor(),
                desc.coordinator() != null ? desc.coordinator().id() : null,
                miembros,
                offsets,
                lagTotal);
    }

    /**
     * Mueve los offsets del grupo al inicio o al final de cada particion del
     * topico. Kafka solo lo permite si el grupo no tiene consumidores
     * conectados, asi que se valida antes para dar un mensaje claro.
     */
    public ConsumerGroupDetailDTO resetearOffsets(String groupId, OffsetResetRequestDTO request) {
        String operacion = "resetear los offsets del consumer group " + groupId;
        ConsumerGroupDescription desc = describirGrupo(groupId, operacion);
        if (!desc.members().isEmpty()) {
            throw new KafkaConflictoException("El consumer group " + groupId + " tiene " + desc.members().size()
                    + " consumidor(es) activo(s); detenlos antes de mover sus offsets");
        }

        TopicDescription topico = esperar(adminClient.describeTopics(List.of(request.topic())).allTopicNames(),
                operacion).get(request.topic());

        Map<TopicPartition, OffsetSpec> pedido = topico.partitions().stream()
                .collect(Collectors.toMap(
                        p -> new TopicPartition(request.topic(), p.partition()),
                        p -> request.strategy() == OffsetResetRequestDTO.Strategy.EARLIEST
                                ? OffsetSpec.earliest()
                                : OffsetSpec.latest()));

        Map<TopicPartition, ListOffsetsResultInfo> destino = esperar(adminClient.listOffsets(pedido).all(), operacion);
        Map<TopicPartition, OffsetAndMetadata> nuevos = destino.entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, e -> new OffsetAndMetadata(e.getValue().offset())));

        esperar(adminClient.alterConsumerGroupOffsets(groupId, nuevos).all(), operacion);
        log.warn("Offsets del consumer group {} en {} movidos a {}", groupId, request.topic(), request.strategy());
        return detalleConsumerGroup(groupId);
    }

    public void eliminarConsumerGroup(String groupId) {
        esperar(adminClient.deleteConsumerGroups(List.of(groupId)).all(),
                "eliminar el consumer group " + groupId);
        log.warn("Consumer group {} eliminado", groupId);
    }

    // ------------------------------------------------------------------
    // Cluster
    // ------------------------------------------------------------------

    public ClusterInfoDTO infoCluster() {
        String operacion = "describir el cluster de Kafka";
        DescribeClusterResult cluster = adminClient.describeCluster();
        String clusterId = esperar(cluster.clusterId(), operacion);
        Node controller = esperar(cluster.controller(), operacion);
        List<ClusterInfoDTO.BrokerDTO> brokers = esperar(cluster.nodes(), operacion).stream()
                .map(n -> new ClusterInfoDTO.BrokerDTO(n.id(), n.host(), n.port(), n.rack()))
                .sorted(Comparator.comparingInt(ClusterInfoDTO.BrokerDTO::id))
                .toList();
        return new ClusterInfoDTO(clusterId, controller != null ? controller.id() : null, brokers);
    }

    // ------------------------------------------------------------------
    // Utilidades
    // ------------------------------------------------------------------

    private ConsumerGroupDescription describirGrupo(String groupId, String operacion) {
        return esperar(adminClient.describeConsumerGroups(List.of(groupId)).all(), operacion).get(groupId);
    }

    private static int factorDeReplicacion(TopicDescription desc) {
        return desc.partitions().isEmpty() ? 0 : desc.partitions().get(0).replicas().size();
    }

    private static void validarNoInterno(String nombre) {
        if (nombre == null || nombre.startsWith(PREFIJO_INTERNO)) {
            throw new KafkaOperacionInvalidaException(
                    "Los topicos internos de Kafka (prefijo '__') no se administran desde este servicio");
        }
    }

    /**
     * Espera el resultado del AdminClient con un timeout acotado y traduce
     * los errores de Kafka a excepciones del dominio de este servicio (que
     * GlobalExceptionHandler convierte en 400/404/409/502).
     */
    private <T> T esperar(KafkaFuture<T> future, String operacion) {
        try {
            return future.get(TIMEOUT_SEGUNDOS, TimeUnit.SECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new KafkaAdminException("Operacion interrumpida al " + operacion, ex);
        } catch (TimeoutException ex) {
            throw new KafkaAdminException("No fue posible " + operacion + ": Kafka no respondio a tiempo", ex);
        } catch (ExecutionException ex) {
            throw traducir(operacion, ex.getCause());
        }
    }

    private static RuntimeException traducir(String operacion, Throwable causa) {
        String detalle = causa != null && causa.getMessage() != null ? causa.getMessage() : "error desconocido";
        String mensaje = "No fue posible " + operacion + ": " + detalle;

        if (causa instanceof TopicExistsException || causa instanceof GroupNotEmptyException) {
            return new KafkaConflictoException(mensaje);
        }
        if (causa instanceof UnknownTopicOrPartitionException || causa instanceof GroupIdNotFoundException) {
            return new KafkaRecursoNoEncontradoException(mensaje);
        }
        if (causa instanceof InvalidTopicException
                || causa instanceof InvalidPartitionsException
                || causa instanceof InvalidReplicationFactorException
                || causa instanceof InvalidConfigurationException
                || causa instanceof InvalidRequestException
                || causa instanceof PolicyViolationException) {
            return new KafkaOperacionInvalidaException(mensaje);
        }
        return new KafkaAdminException("No fue posible " + operacion, causa);
    }
}
