package cloud.cholewa.amx.service;

import cloud.cholewa.amx.frameserver.FrameServerClient;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.time.Clock;
import java.time.LocalDateTime;
import java.time.temporal.ChronoUnit;

//The wake of the LG television at the treadmill (HAS-537, for media-service): the Television master, in the subnet of
//the television, broadcasts the magic packets - a packet from the cluster cannot wake it (HAS-532). Sent once, never
//repeated; answers when the master took it, to the second
@Slf4j
@Service
@RequiredArgsConstructor
public class TelevisionWakeService {

    private final FrameServerClient frameServerClient;
    private final Clock clock;

    public Mono<LocalDateTime> wake() {
        return frameServerClient.wakeTelevision()
            .doOnSubscribe(subscription -> log.info("Waking the television at the treadmill"))
            .then(Mono.fromSupplier(() -> LocalDateTime.now(clock).truncatedTo(ChronoUnit.SECONDS)));
    }
}
