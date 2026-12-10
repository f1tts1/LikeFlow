package com.likeflow.thumb.listener.thumb.msg;

import com.fasterxml.jackson.annotation.JsonFormat;

import java.time.LocalDateTime;
import java.util.UUID;

public record ThumbEvent(
        @JsonFormat(shape = JsonFormat.Shape.STRING) Long userId,
        @JsonFormat(shape = JsonFormat.Shape.STRING) Long blogId,
        EventType type,
        @JsonFormat(shape = JsonFormat.Shape.STRING) LocalDateTime eventTime,
        int schemaVersion,
        String epoch,
        @JsonFormat(shape = JsonFormat.Shape.STRING) long version) {

    public enum EventType { INCR, DECR }

    public void validate() {
        if (userId == null || userId <= 0 || blogId == null || blogId <= 0 || type == null || eventTime == null
                || schemaVersion != 1 || epoch == null || !UUID.fromString(epoch).toString().equals(epoch) || version < 1) {
            throw new IllegalArgumentException("Invalid thumb event");
        }
    }

    public boolean liked() {
        return type == EventType.INCR;
    }

    public String key() {
        return epoch + ":" + version;
    }
}
