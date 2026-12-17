package com.likeflow.thumb;

import com.likeflow.thumb.common.ApiException;
import com.likeflow.thumb.controller.ThumbController;
import com.likeflow.thumb.model.dto.thumb.DoThumbRequest;
import com.likeflow.thumb.service.ThumbService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.mock.web.MockHttpServletRequest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class ThumbControllerMetricsTest {
    @Test
    void countsLegacyDoAndClassifiesFailuresWithoutChangingTheResult() {
        var registry = new SimpleMeterRegistry();
        var service = mock(ThumbService.class);
        var controller = new ThumbController(service, registry);
        var payload = new DoThumbRequest(201L);
        var request = new MockHttpServletRequest();
        var conflict = new ApiException(HttpStatus.CONFLICT, 40900, "Already liked");
        var unknown = new ApiException(HttpStatus.SERVICE_UNAVAILABLE, 50301, "Unknown");
        when(service.doThumb(payload, request)).thenReturn(true).thenThrow(conflict);
        when(service.undoThumb(payload, request)).thenThrow(unknown);

        assertThat(controller.doThumb(payload, request).data()).isTrue();
        assertThatThrownBy(() -> controller.doThumb(payload, request)).isSameAs(conflict);
        assertThatThrownBy(() -> controller.undoThumb(payload, request)).isSameAs(unknown);
        assertThat(registry.get("thumb.success.count").counter().count()).isEqualTo(1);
        assertThat(registry.get("thumb.failure.count").counter().count()).isEqualTo(1);
        assertThat(registry.get("likeflow.thumb.requests").tags("action", "do", "outcome", "accepted")
                .counter().count()).isEqualTo(1);
        assertThat(registry.get("likeflow.thumb.requests").tags("action", "do", "outcome", "conflict")
                .counter().count()).isEqualTo(1);
        assertThat(registry.get("likeflow.thumb.requests").tags("action", "undo", "outcome", "unknown")
                .counter().count()).isEqualTo(1);
    }
}
