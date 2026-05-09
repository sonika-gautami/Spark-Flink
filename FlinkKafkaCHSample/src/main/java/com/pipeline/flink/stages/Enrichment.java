package com.pipeline.flink.stages;

import com.pipeline.flink.model.Event;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.configuration.Configuration;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

/**
 * Lightweight enrichment stage (Spark sample uses broadcast joins).
 *
 * For this sample we load small CSV maps from resources:
 * - user_id -> region
 */
public final class Enrichment extends RichMapFunction<Event, Event> {
  private transient Map<String, String> userRegion;

  @Override
  public void open(Configuration parameters) throws Exception {
    this.userRegion = loadUserRegion("/enrichment/user_region.csv");
  }

  @Override
  public Event map(Event e) {
    if (e.region == null || e.region.trim().isEmpty()) {
      String r = userRegion.get(e.user_id);
      if (r != null) e.region = r;
    }
    if (e.region == null || e.region.trim().isEmpty()) e.region = "unknown";
    return e;
  }

  private static Map<String, String> loadUserRegion(String resourcePath) throws Exception {
    InputStream in = Enrichment.class.getResourceAsStream(resourcePath);
    if (in == null) {
      return java.util.Collections.emptyMap();
    }
    Map<String, String> m = new HashMap<>();
    try (BufferedReader br = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
      String line;
      while ((line = br.readLine()) != null) {
        String trimmed = line.trim();
        if (trimmed.isEmpty() || trimmed.startsWith("#")) continue;
        String[] parts = trimmed.split(",", -1);
        if (parts.length < 2) continue;
        String userId = parts[0].trim();
        String region = parts[1].trim();
        if (!userId.isEmpty() && !region.isEmpty()) {
          m.put(userId, region);
        }
      }
    }
    return m;
  }
}

