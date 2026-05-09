package com.pipeline.flink.model;

public final class AggregatedEvent {
  public long windowStartMs;
  public long windowEndMs;
  public String userId;
  public String eventType;
  public String region;
  public long totalEvents;
  public double totalRevenue;
  public long totalItemsSold;

  public AggregatedEvent() {}

  public AggregatedEvent(
      long windowStartMs,
      long windowEndMs,
      String userId,
      String eventType,
      String region,
      long totalEvents,
      double totalRevenue,
      long totalItemsSold
  ) {
    this.windowStartMs = windowStartMs;
    this.windowEndMs = windowEndMs;
    this.userId = userId;
    this.eventType = eventType;
    this.region = region;
    this.totalEvents = totalEvents;
    this.totalRevenue = totalRevenue;
    this.totalItemsSold = totalItemsSold;
  }
}

