package com.pipeline.flink.model;

public final class Item {
  public String sku;
  public long quantity;
  public double price;

  public Item() {}

  public Item(String sku, long quantity, double price) {
    this.sku = sku;
    this.quantity = quantity;
    this.price = price;
  }
}

