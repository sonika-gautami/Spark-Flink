package com.pipeline.flink.stages;

import com.pipeline.flink.model.Event;

import java.util.UUID;

public final class RecordFilter {
  private RecordFilter() {}

  public static boolean isValid(Event e) {
    if (e == null) return false;
    if (e.user_id == null || e.user_id.trim().isEmpty()) return false;
    if (!isUuid(e.user_id)) return false;
    if (e.event_type == null || e.event_type.trim().isEmpty()) return false;
    if (e.event_time_ms <= 0) return false;
    return true;
  }

  private static boolean isUuid(String s) {
    try {
      UUID.fromString(s);
      return true;
    } catch (Exception ignored) {
      return false;
    }
  }
}

