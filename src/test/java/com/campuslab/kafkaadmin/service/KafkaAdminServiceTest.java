package com.campuslab.kafkaadmin.service;

import com.campuslab.kafkaadmin.dto.ConsumerGroupDetailDTO;
import com.campuslab.kafkaadmin.dto.OffsetResetRequestDTO;
import com.campuslab.kafkaadmin.dto.TopicCreateRequestDTO;
import com.campuslab.kafkaadmin.dto.TopicInfoDTO;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.AlterConfigsResult;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.CreateTopicsResult;
import org.apache.kafka.clients.admin.DescribeConsumerGroupsResult;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.ListTopicsResult;
import org.apache.kafka.clients.admin.MemberAssignment;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.admin.TopicListing;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.ConsumerGroupState;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KafkaAdminServiceTest {

    private AdminClient adminClient;
    private KafkaAdminService service;

    @BeforeEach
    void setUp() {
        adminClient = mock(AdminClient.class);
        service = new KafkaAdminService(adminClient);
    }

    @Test
    void listarTopicos_calculaParticionesYFactorDeReplicacion() {
        Node b1 = new Node(1, "kafka-1", 9092);
        Node b2 = new Node(2, "kafka-2", 9092);
        TopicListing listing = new TopicListing("bookings.events", Uuid.randomUuid(), false);
        TopicDescription descripcion = new TopicDescription("bookings.events", false, List.of(
                new TopicPartitionInfo(0, b1, List.of(b1, b2), List.of(b1, b2)),
                new TopicPartitionInfo(1, b2, List.of(b2, b1), List.of(b2, b1)),
                new TopicPartitionInfo(2, b1, List.of(b1, b2), List.of(b1))));

        ListTopicsResult listTopics = mock(ListTopicsResult.class);
        when(listTopics.listings()).thenReturn(KafkaFuture.<Collection<TopicListing>>completedFuture(List.of(listing)));
        when(adminClient.listTopics()).thenReturn(listTopics);

        DescribeTopicsResult describeTopics = mock(DescribeTopicsResult.class);
        when(describeTopics.allTopicNames()).thenReturn(KafkaFuture.completedFuture(Map.of("bookings.events", descripcion)));
        when(adminClient.describeTopics(anyCollection())).thenReturn(describeTopics);

        List<TopicInfoDTO> topicos = service.listarTopicos();

        assertThat(topicos).containsExactly(new TopicInfoDTO("bookings.events", 3, 2, false));
    }

    @Test
    void kafkaNoResponde_lanzaKafkaAdminException() {
        KafkaFutureImpl<Collection<TopicListing>> fallido = new KafkaFutureImpl<>();
        fallido.completeExceptionally(new TimeoutException("broker no disponible"));

        ListTopicsResult listTopics = mock(ListTopicsResult.class);
        when(listTopics.listings()).thenReturn(fallido);
        when(adminClient.listTopics()).thenReturn(listTopics);

        assertThatThrownBy(() -> service.listarTopicos())
                .isInstanceOf(KafkaAdminException.class)
                .hasMessageContaining("topicos");
    }

    @Test
    void crearTopico_enviaParticionesReplicasYConfigs() {
        CreateTopicsResult resultado = mock(CreateTopicsResult.class);
        when(resultado.all()).thenReturn(KafkaFuture.completedFuture(null));
        when(adminClient.createTopics(anyCollection())).thenReturn(resultado);

        Map<String, String> configs = Map.of("retention.ms", "604800000", "cleanup.policy", "delete");
        TopicInfoDTO creado = service.crearTopico(new TopicCreateRequestDTO("test.events", 3, (short) 2, configs));

        @SuppressWarnings("unchecked")
        ArgumentCaptor<Collection<NewTopic>> captor = ArgumentCaptor.forClass(Collection.class);
        verify(adminClient).createTopics(captor.capture());
        NewTopic enviado = captor.getValue().iterator().next();

        assertThat(enviado.name()).isEqualTo("test.events");
        assertThat(enviado.numPartitions()).isEqualTo(3);
        assertThat(enviado.replicationFactor()).isEqualTo((short) 2);
        assertThat(enviado.configs()).containsAllEntriesOf(configs);
        assertThat(creado).isEqualTo(new TopicInfoDTO("test.events", 3, 2, false));
    }

    @Test
    void crearTopicoQueYaExiste_lanzaConflicto() {
        KafkaFutureImpl<Void> fallido = new KafkaFutureImpl<>();
        fallido.completeExceptionally(new TopicExistsException("Topic 'bookings.events' already exists."));
        CreateTopicsResult resultado = mock(CreateTopicsResult.class);
        when(resultado.all()).thenReturn(fallido);
        when(adminClient.createTopics(anyCollection())).thenReturn(resultado);

        assertThatThrownBy(() -> service.crearTopico(
                new TopicCreateRequestDTO("bookings.events", 3, (short) 1, null)))
                .isInstanceOf(KafkaConflictoException.class);
    }

    @Test
    void topicosInternos_noSePuedenModificarNiEliminar() {
        assertThatThrownBy(() -> service.eliminarTopico("__consumer_offsets"))
                .isInstanceOf(KafkaOperacionInvalidaException.class);
        assertThatThrownBy(() -> service.crearTopico(new TopicCreateRequestDTO("__interno", 1, (short) 1, null)))
                .isInstanceOf(KafkaOperacionInvalidaException.class);

        verify(adminClient, never()).deleteTopics(anyCollection());
        verify(adminClient, never()).createTopics(anyCollection());
    }

    @Test
    void actualizarConfiguraciones_valorNullVuelveAlDefault() {
        AlterConfigsResult resultado = mock(AlterConfigsResult.class);
        when(resultado.all()).thenReturn(KafkaFuture.completedFuture(null));
        when(adminClient.incrementalAlterConfigs(anyMap())).thenReturn(resultado);
        // detalleTopico posterior: no interesa en este test, se corta con 404
        DescribeTopicsResult describe = mock(DescribeTopicsResult.class);
        KafkaFutureImpl<Map<String, TopicDescription>> noExiste = new KafkaFutureImpl<>();
        noExiste.completeExceptionally(new org.apache.kafka.common.errors.UnknownTopicOrPartitionException("x"));
        when(describe.allTopicNames()).thenReturn(noExiste);
        when(adminClient.describeTopics(anyCollection())).thenReturn(describe);

        Map<String, String> cambios = new HashMap<>();
        cambios.put("retention.ms", "86400000");
        cambios.put("min.insync.replicas", null);

        assertThatThrownBy(() -> service.actualizarConfiguraciones("bookings.events", cambios))
                .isInstanceOf(KafkaRecursoNoEncontradoException.class);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<Map<ConfigResource, Collection<AlterConfigOp>>> captor = ArgumentCaptor.forClass(Map.class);
        verify(adminClient).incrementalAlterConfigs(captor.capture());
        Collection<AlterConfigOp> ops = captor.getValue()
                .get(new ConfigResource(ConfigResource.Type.TOPIC, "bookings.events"));

        assertThat(ops).anySatisfy(op -> {
            assertThat(op.configEntry().name()).isEqualTo("retention.ms");
            assertThat(op.opType()).isEqualTo(AlterConfigOp.OpType.SET);
        });
        assertThat(ops).anySatisfy(op -> {
            assertThat(op.configEntry().name()).isEqualTo("min.insync.replicas");
            assertThat(op.opType()).isEqualTo(AlterConfigOp.OpType.DELETE);
        });
    }

    @Test
    void detalleConsumerGroup_calculaLagPorParticion() {
        TopicPartition p0 = new TopicPartition("bookings.events", 0);
        TopicPartition p1 = new TopicPartition("bookings.events", 1);
        Node coordinador = new Node(1, "kafka-1", 9092);
        MemberDescription miembro = new MemberDescription("m-1", Optional.empty(), "audit-0", "/10.0.0.5",
                new MemberAssignment(Set.of(p0, p1)));
        grupoDescrito(new ConsumerGroupDescription("audit-svc", false, List.of(miembro),
                "cooperative-sticky", ConsumerGroupState.STABLE, coordinador));

        ListConsumerGroupOffsetsResult offsets = mock(ListConsumerGroupOffsetsResult.class);
        when(offsets.partitionsToOffsetAndMetadata()).thenReturn(KafkaFuture.completedFuture(
                Map.of(p0, new OffsetAndMetadata(10), p1, new OffsetAndMetadata(7))));
        when(adminClient.listConsumerGroupOffsets(anyString())).thenReturn(offsets);

        ListOffsetsResult finales = mock(ListOffsetsResult.class);
        when(finales.all()).thenReturn(KafkaFuture.completedFuture(Map.of(
                p0, new ListOffsetsResult.ListOffsetsResultInfo(12, -1, Optional.empty()),
                p1, new ListOffsetsResult.ListOffsetsResultInfo(7, -1, Optional.empty()))));
        when(adminClient.listOffsets(anyMap())).thenReturn(finales);

        ConsumerGroupDetailDTO detalle = service.detalleConsumerGroup("audit-svc");

        assertThat(detalle.state()).isEqualTo("Stable");
        assertThat(detalle.totalLag()).isEqualTo(2);
        assertThat(detalle.offsets()).extracting(ConsumerGroupDetailDTO.PartitionOffsetDTO::lag).containsExactly(2L, 0L);
        assertThat(detalle.members()).singleElement()
                .satisfies(m -> assertThat(m.assignedPartitions()).containsExactly("bookings.events-0", "bookings.events-1"));
    }

    @Test
    void resetearOffsets_conConsumidoresActivos_lanzaConflicto() {
        MemberDescription miembro = new MemberDescription("m-1", Optional.empty(), "report-0", "/10.0.0.6",
                new MemberAssignment(Set.of()));
        grupoDescrito(new ConsumerGroupDescription("report-svc", false, List.of(miembro),
                "range", ConsumerGroupState.STABLE, null));

        assertThatThrownBy(() -> service.resetearOffsets("report-svc",
                new OffsetResetRequestDTO("bookings.events", OffsetResetRequestDTO.Strategy.EARLIEST)))
                .isInstanceOf(KafkaConflictoException.class)
                .hasMessageContaining("activo");

        verify(adminClient, never()).alterConsumerGroupOffsets(anyString(), any());
    }

    private void grupoDescrito(ConsumerGroupDescription descripcion) {
        DescribeConsumerGroupsResult resultado = mock(DescribeConsumerGroupsResult.class);
        when(resultado.all()).thenReturn(KafkaFuture.completedFuture(Map.of(descripcion.groupId(), descripcion)));
        when(adminClient.describeConsumerGroups(anyCollection())).thenReturn(resultado);
    }
}
