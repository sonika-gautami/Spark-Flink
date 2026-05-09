package com.pipeline.flink.model;

import java.util.List;

public final class Event {
  public String user_id;
  public String event_type;
  public String region;
  public long event_time_ms;
  public List<Item> items;

  public Event() {}

  public Event(String userId, String eventType, String region, long eventTimeMs, List<Item> items) {
    this.user_id = userId;
    this.event_type = eventType;
    this.region = region;
    this.event_time_ms = eventTimeMs;
    this.items = items;
  }
}

