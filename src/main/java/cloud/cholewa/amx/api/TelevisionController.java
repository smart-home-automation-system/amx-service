package cloud.cholewa.amx.api;

import cloud.cholewa.amx.api.model.FrameSentResponse;
import cloud.cholewa.amx.service.TelevisionWakeService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

//The wake of the LG television at the treadmill (HAS-537), called by media-service and routed by the /amx/** route of
//the gateway. 202 with sentAt: the frame server of the Television master took the line wol and started its burst,
//which says nothing of the television - media-service confirms the wake by its readings. A failure is answered like a
//command for an Eaton actuator: 502 FRAME_SERVER_UNAVAILABLE / FRAME_REFUSED, 504 FRAME_SERVER_TIMEOUT
@RestController
@RequestMapping("/amx/television")
@RequiredArgsConstructor
public class TelevisionController {

    private final TelevisionWakeService televisionWakeService;

    @PostMapping("/wake")
    Mono<ResponseEntity<FrameSentResponse>> wake() {
        return televisionWakeService.wake()
            .map(sentAt -> ResponseEntity.accepted().body(new FrameSentResponse(sentAt)));
    }
}
