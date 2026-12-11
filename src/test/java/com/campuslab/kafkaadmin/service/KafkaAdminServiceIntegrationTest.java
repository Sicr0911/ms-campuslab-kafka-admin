package com.campuslab.kafkaadmin.service;

import com.campuslab.kafkaadmin.dto.ClusterInfoDTO;
import com.campuslab.kafkaadmin.dto.ConsumerGroupDetailDTO;
import com.campuslab.kafkaadmin.dto.OffsetResetRequestDTO;
import com.campuslab.kafkaadmin.dto.TopicCreateRequestDTO;
import com.campuslab.kafkaadmin.dto.TopicDetailDTO;
import com.campuslab.kafkaadmin.dto.TopicInfoDTO;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.condition.EmbeddedKafkaCondition;
import org.springframework.kafka.test.context.EmbeddedKafka;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * Prueba de integracion REAL: KafkaAdminService contra un cluster Kafka
 * embebido de 3 brokers (sin mocks). Recorre el ciclo completo de
 * administracion de topicos, configuraciones y consumer groups.
 */
@EmbeddedKafka(count = 3)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class KafkaAdminServiceIntegrationTest {

    private static AdminClient adminClient;
    private static KafkaAdminService service;
    private static String brokers;

    @BeforeAll
    static void conectar() {
        EmbeddedKafkaBroker broker = EmbeddedKafkaCondition.getBroker();
        brokers = broker.getBrokersAsString();
        adminClient = AdminClient.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, brokers));
        service = new KafkaAdminService(adminClient);
    }

    @AfterAll
    static void cerrar() {
        adminClient.close();
    }

    @Test
    void clusterTieneTresBrokers() {
        ClusterInfoDTO cluster = service.infoCluster();
        System.out.println("[EVIDENCIA] cluster=" + cluster);

        assertThat(cluster.brokers()).hasSize(3);
        assertThat(cluster.clusterId()).isNotBlank();
    }

    /*
     * Va al final: con el broker embebido corriendo sobre Windows, Kafka no
     * puede renombrar la carpeta del topico al borrarlo (KAFKA-1194) y apaga
     * los brokers despues de eliminarlo. En Linux/Docker no pasa.
     */
    @Test
    @Order(Integer.MAX_VALUE) // despues de los metodos sin @Order (que valen Integer.MAX_VALUE / 2)
    void cicloCompletoDeUnTopico_crearModificarAmpliarEliminar() {
        // Crear con particiones, replicas y configuraciones
        service.crearTopico(new TopicCreateRequestDTO("it.reservas", 3, (short) 3,
                Map.of("retention.ms", "604800000", "cleanup.policy", "delete", "min.insync.replicas", "2")));

        TopicDetailDTO creado = await().atMost(Duration.ofSeconds(15)).ignoreExceptions()
                .until(() -> service.detalleTopico("it.reservas"), d -> d.partitionCount() == 3);
        System.out.println("[EVIDENCIA] creado: particiones=" + creado.partitionCount()
                + " replicas=" + creado.replicationFactor() + " ISR p0=" + creado.partitions().get(0).isr()
                + " retention.ms=" + config(creado, "retention.ms")
                + " min.insync.replicas=" + config(creado, "min.insync.replicas"));

        assertThat(creado.replicationFactor()).isEqualTo(3);
        assertThat(creado.partitions()).allSatisfy(p -> assertThat(p.isr()).hasSize(3));
        assertThat(config(creado, "retention.ms")).isEqualTo("604800000");
        assertThat(config(creado, "min.insync.replicas")).isEqualTo("2");

        // Topico duplicado -> conflicto
        assertThatThrownBy(() -> service.crearTopico(
                new TopicCreateRequestDTO("it.reservas", 3, (short) 3, null)))
                .isInstanceOf(KafkaConflictoException.class);

        // Factor de replicacion mayor a la cantidad de brokers -> invalido
        assertThatThrownBy(() -> service.crearTopico(
                new TopicCreateRequestDTO("it.imposible", 1, (short) 5, null)))
                .isInstanceOf(KafkaOperacionInvalidaException.class);

        // Modificar configuraciones: cambiar retencion y volver min.insync al default
        Map<String, String> cambios = new HashMap<>();
        cambios.put("retention.ms", "86400000");
        cambios.put("min.insync.replicas", null);
        TopicDetailDTO modificado = service.actualizarConfiguraciones("it.reservas", cambios);
        System.out.println("[EVIDENCIA] modificado: retention.ms=" + config(modificado, "retention.ms")
                + " min.insync.replicas=" + config(modificado, "min.insync.replicas")
                + " (default=" + entrada(modificado, "min.insync.replicas").isDefault() + ")");

        assertThat(config(modificado, "retention.ms")).isEqualTo("86400000");
        assertThat(entrada(modificado, "min.insync.replicas").isDefault()).isTrue();

        // Aumentar particiones (y no permitir reducirlas)
        TopicDetailDTO ampliado = service.aumentarParticiones("it.reservas", 6);
        System.out.println("[EVIDENCIA] ampliado a " + ampliado.partitionCount() + " particiones");
        assertThat(ampliado.partitionCount()).isEqualTo(6);
        assertThatThrownBy(() -> service.aumentarParticiones("it.reservas", 2))
                .isInstanceOf(KafkaOperacionInvalidaException.class);

        // Eliminar
        service.eliminarTopico("it.reservas");
        await().atMost(Duration.ofSeconds(15)).until(() ->
                service.listarTopicos().stream().map(TopicInfoDTO::name).noneMatch("it.reservas"::equals));
        System.out.println("[EVIDENCIA] it.reservas eliminado; topicos=" +
                service.listarTopicos().stream().map(TopicInfoDTO::name).toList());

        assertThatThrownBy(() -> service.detalleTopico("it.reservas"))
                .isInstanceOf(KafkaRecursoNoEncontradoException.class);
    }

    @Test
    void consumerGroup_lagResetYEliminacion() {
        service.crearTopico(new TopicCreateRequestDTO("it.lag", 1, (short) 1, null));
        await().atMost(Duration.ofSeconds(15)).ignoreExceptions()
                .until(() -> service.detalleTopico("it.lag") != null);

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class))) {
            for (int i = 0; i < 5; i++) {
                producer.send(new ProducerRecord<>("it.lag", "k" + i, "m" + i));
            }
            producer.flush();
        }

        // Un consumidor del grupo "it-group" procesa y confirma solo 3 de 5 mensajes
        TopicPartition p0 = new TopicPartition("it.lag", 0);
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers,
                ConsumerConfig.GROUP_ID_CONFIG, "it-group",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class))) {
            consumer.subscribe(List.of("it.lag"));
            await().atMost(Duration.ofSeconds(20)).until(() -> !consumer.poll(Duration.ofMillis(500)).isEmpty());

            // Mientras el consumidor esta conectado, no se pueden mover los offsets
            ConsumerGroupDetailDTO activo = service.detalleConsumerGroup("it-group");
            System.out.println("[EVIDENCIA] grupo activo: estado=" + activo.state() + " miembros=" + activo.members());
            assertThat(activo.members()).hasSize(1);
            assertThatThrownBy(() -> service.resetearOffsets("it-group",
                    new OffsetResetRequestDTO("it.lag", OffsetResetRequestDTO.Strategy.EARLIEST)))
                    .isInstanceOf(KafkaConflictoException.class);

            consumer.commitSync(Map.of(p0, new OffsetAndMetadata(3)));
        }

        ConsumerGroupDetailDTO detalle = await().atMost(Duration.ofSeconds(30)).ignoreExceptions()
                .until(() -> service.detalleConsumerGroup("it-group"), d -> d.members().isEmpty());
        System.out.println("[EVIDENCIA] grupo detenido: estado=" + detalle.state() + " offsets=" + detalle.offsets()
                + " lagTotal=" + detalle.totalLag());
        assertThat(detalle.offsets()).singleElement().satisfies(o -> {
            assertThat(o.committedOffset()).isEqualTo(3);
            assertThat(o.endOffset()).isEqualTo(5);
            assertThat(o.lag()).isEqualTo(2);
        });

        // Reset a EARLIEST: el grupo volvera a procesar los 5 mensajes
        ConsumerGroupDetailDTO reseteado = service.resetearOffsets("it-group",
                new OffsetResetRequestDTO("it.lag", OffsetResetRequestDTO.Strategy.EARLIEST));
        System.out.println("[EVIDENCIA] tras reset EARLIEST: lagTotal=" + reseteado.totalLag());
        assertThat(reseteado.totalLag()).isEqualTo(5);

        // Eliminar el grupo
        service.eliminarConsumerGroup("it-group");
        assertThat(service.listarConsumerGroups()).noneMatch(g -> g.groupId().equals("it-group"));
        System.out.println("[EVIDENCIA] it-group eliminado");
    }

    private static String config(TopicDetailDTO detalle, String nombre) {
        return entrada(detalle, nombre).value();
    }

    private static TopicDetailDTO.ConfigEntryDTO entrada(TopicDetailDTO detalle, String nombre) {
        return detalle.configs().stream().filter(c -> c.name().equals(nombre)).findFirst().orElseThrow();
    }
}
