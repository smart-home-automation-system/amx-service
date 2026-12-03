package cloud.cholewa.amx.service;

import cloud.cholewa.amx.frameserver.FrameServerClient;
import cloud.cholewa.amx.infrastructure.error.CustomError;
import cloud.cholewa.amx.infrastructure.error.EatonCommandException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.HttpStatus;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Clock;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;

import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

//the wake of the television (HAS-537): the line wol once, the answer the local time of the house to the second
@ExtendWith(MockitoExtension.class)
class TelevisionWakeServiceTest {

    private static final Clock CLOCK = Clock.fixed(Instant.parse("2026-12-03T17:30:05.700Z"), ZoneId.of("Europe/Warsaw"));
    private static final LocalDateTime SENT_AT = LocalDateTime.of(2026, 12, 3, 18, 30, 5);

    @Mock
    private FrameServerClient frameServerClient;

    private TelevisionWakeService sut;

    @BeforeEach
    void setUp() {
        sut = new TelevisionWakeService(frameServerClient, CLOCK);
    }

    @Test
    void should_answer_with_the_time_the_master_took_the_wake() {
        when(frameServerClient.wakeTelevision()).thenReturn(Mono.empty());

        sut.wake()
            .as(StepVerifier::create)
            .expectNext(SENT_AT)
            .verifyComplete();

        verify(frameServerClient, times(1)).wakeTelevision();
    }

    //a refused or lost line is the failure of the client as it is - never sent again
    @Test
    void should_fail_with_the_failure_of_the_frame_server() {
        final EatonCommandException refused =
            new EatonCommandException(HttpStatus.BAD_GATEWAY, CustomError.FRAME_REFUSED, "refused");
        when(frameServerClient.wakeTelevision()).thenReturn(Mono.error(refused));

        sut.wake()
            .as(StepVerifier::create)
            .expectErrorMatches(failure -> failure == refused)
            .verify();

        verify(frameServerClient, times(1)).wakeTelevision();
    }
}
