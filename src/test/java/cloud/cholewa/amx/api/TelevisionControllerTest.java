package cloud.cholewa.amx.api;

import cloud.cholewa.amx.config.ExceptionHandlerConfig;
import cloud.cholewa.amx.infrastructure.error.CustomError;
import cloud.cholewa.amx.infrastructure.error.EatonCommandException;
import cloud.cholewa.amx.service.TelevisionWakeService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webflux.test.autoconfigure.WebFluxTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpStatus;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Mono;

import java.time.LocalDateTime;

import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

//what media-service gets for the wake of the television (HAS-537): 202 with sentAt, or the status and the code of the
//cause - those of an Eaton command, the same socket
@Import(ExceptionHandlerConfig.class)
@WebFluxTest(TelevisionController.class)
class TelevisionControllerTest {

    private static final LocalDateTime SENT_AT = LocalDateTime.of(2026, 12, 3, 18, 30, 5);

    @Autowired
    private WebTestClient webTestClient;

    @MockitoBean
    private TelevisionWakeService televisionWakeService;

    @Test
    void should_accept_the_wake_and_say_when_the_master_took_it() {
        when(televisionWakeService.wake()).thenReturn(Mono.just(SENT_AT));

        webTestClient.post()
            .uri("/amx/television/wake")
            .exchange()
            .expectStatus().isAccepted()
            .expectBody()
            .jsonPath("$.sentAt").isEqualTo("2026-12-03T18:30:05");
    }

    @ParameterizedTest
    @CsvSource({
        "BAD_GATEWAY, FRAME_SERVER_UNAVAILABLE, 502",
        "BAD_GATEWAY, FRAME_REFUSED, 502",
        "GATEWAY_TIMEOUT, FRAME_SERVER_TIMEOUT, 504"
    })
    void should_answer_a_failed_wake_with_its_status_and_code(final HttpStatus status, final CustomError error,
                                                              final int expected) {
        when(televisionWakeService.wake()).thenReturn(Mono.error(new EatonCommandException(status, error, "failed")));

        webTestClient.post()
            .uri("/amx/television/wake")
            .exchange()
            .expectStatus().isEqualTo(expected)
            .expectBody()
            .jsonPath("$.errors[0].code").isEqualTo(error.name());
    }

    //the wake is a POST: a GET of the same path wakes nothing
    @Test
    void should_not_wake_on_a_get() {
        webTestClient.get()
            .uri("/amx/television/wake")
            .exchange()
            .expectStatus().isEqualTo(405);

        verifyNoInteractions(televisionWakeService);
    }
}
