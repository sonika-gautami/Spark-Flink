package com.pipeline.flink.model;

public final class EnrichedItemEvent {
  public String userId;
  public String eventType;
  public String region;
  public long eventTimeMs;

  public long quantity;
  public double price;

  public EnrichedItemEvent() {}

  public EnrichedItemEvent(
      String userId,
      String eventType,
      String region,
      long eventTimeMs,
      long quantity,
      double price
  ) {
    this.userId = userId;
    this.eventType = eventType;
    this.region = region;
    this.eventTimeMs = eventTimeMs;
    this.quantity = quantity;
    this.price = price;
  }
}

