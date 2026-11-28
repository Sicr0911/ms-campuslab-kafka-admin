package com.campuslab.kafkaadmin;

import com.campuslab.kafkaadmin.dto.TopicInfoDTO;
import com.campuslab.kafkaadmin.service.KafkaAdminException;
import com.campuslab.kafkaadmin.service.KafkaAdminService;
import com.campuslab.kafkaadmin.service.KafkaConflictoException;
import com.campuslab.kafkaadmin.service.KafkaRecursoNoEncontradoException;
import org.apache.kafka.clients.admin.AdminClient;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.http.MediaType;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.test.web.servlet.MockMvc;

import java.util.List;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.jwt;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Carga el contexto completo sin un cluster Kafka real (AdminClient
 * simulado) y verifica la seguridad y el manejo de errores de la API.
 */
@SpringBootTest
@AutoConfigureMockMvc
class MsCampuslabKafkaAdminApplicationTests {

    @Autowired
    private MockMvc mockMvc;

    @MockBean
    private AdminClient adminClient;

    @MockBean
    private KafkaAdminService service;

    @Test
    void contextLoads_yAdminListaTopicos() throws Exception {
        when(service.listarTopicos()).thenReturn(List.of(new TopicInfoDTO("bookings.events", 3, 1, false)));

        mockMvc.perform(get("/api/admin/kafka/topics")
                        .with(jwt().authorities(new SimpleGrantedAuthority("ROLE_ADMIN"))))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].name").value("bookings.events"))
                .andExpect(jsonPath("$[0].partitionCount").value(3));
    }

    @Test
    void sinToken_responde401() throws Exception {
        mockMvc.perform(get("/api/admin/kafka/topics"))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void sinRolAdmin_responde403() throws Exception {
        mockMvc.perform(get("/api/admin/kafka/topics")
                        .with(jwt().authorities(new SimpleGrantedAuthority("ROLE_AUDITOR"))))
                .andExpect(status().isForbidden());
    }

    @Test
    void crearTopicoSinParticiones_responde400() throws Exception {
        mockMvc.perform(post("/api/admin/kafka/topics")
                        .with(jwt().authorities(new SimpleGrantedAuthority("ROLE_ADMIN")))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"nuevo.topico\",\"partitions\":0,\"replicationFactor\":1}"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void crearTopicoValido_responde201() throws Exception {
        when(service.crearTopico(any())).thenReturn(new TopicInfoDTO("nuevo.topico", 3, 1, false));

        mockMvc.perform(post("/api/admin/kafka/topics")
                        .with(jwt().authorities(new SimpleGrantedAuthority("ROLE_ADMIN")))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"name":"nuevo.topico","partitions":3,"replicationFactor":1,
                                 "configs":{"retention.ms":"86400000"}}
                                """))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.name").value("nuevo.topico"));
    }

    @Test
    void eliminarTopicoInexistente_responde404() throws Exception {
        doThrow(new KafkaRecursoNoEncontradoException("no existe")).when(service).eliminarTopico("no.existe");

        mockMvc.perform(delete("/api/admin/kafka/topics/no.existe")
                        .with(jwt().authorities(new SimpleGrantedAuthority("ROLE_ADMIN"))))
                .andExpect(status().isNotFound());
    }

    @Test
    void eliminarConsumerGroupConMiembros_responde409() throws Exception {
        doThrow(new KafkaConflictoException("grupo con miembros")).when(service).eliminarConsumerGroup("audit-svc");

        mockMvc.perform(delete("/api/admin/kafka/consumer-groups/audit-svc")
                        .with(jwt().authorities(new SimpleGrantedAuthority("ROLE_ADMIN"))))
                .andExpect(status().isConflict());
    }

    @Test
    void kafkaNoDisponible_responde502() throws Exception {
        when(service.listarConsumerGroups()).thenThrow(new KafkaAdminException("Kafka caido", null));

        mockMvc.perform(get("/api/admin/kafka/consumer-groups")
                        .with(jwt().authorities(new SimpleGrantedAuthority("ROLE_ADMIN"))))
                .andExpect(status().isBadGateway());
    }
}
