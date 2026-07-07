package com.ntt.traffic

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

/**
 * Reconstructs closed RADIUS sessions [session_start, session_end] from raw
 * Start / Stop / Interim-Update accounting events.
 *
 * Correctness handling for the temporal IP->user join:
 *   - IPs are dynamically reassigned, so a session window must be bounded.
 *   - Missing Stop (NAS reboot / packet loss) => open-ended window => would wrongly
 *     claim the NEXT subscriber's traffic on the reused IP.
 *   - Defense: session_end = least(observed Stop, next Start on same IP, start + TTL cap).
 */
object SessionBuilder {

  def build(spark: SparkSession, radiusRaw: DataFrame): DataFrame = {
    import spark.implicits._

    // Collapse the event stream into one row per session with first Start / last Stop.
    val perSession = radiusRaw
      .groupBy($"acct_session_id", $"framed_ip", $"user_name",
               $"msisdn", $"imsi", $"apn", $"cell_id", $"rat_type")
      .agg(
        min(when($"event_type" === "Start", $"event_ts")).as("session_start"),
        max(when($"event_type" === "Stop",  $"event_ts")).as("stop_ts"),
        // if no explicit Start (late join), fall back to earliest event seen
        min($"event_ts").as("first_seen")
      )
      .withColumn("session_start", coalesce($"session_start", $"first_seen"))

    // next Start on the same IP closes any prior open session on that IP
    val wIp = Window.partitionBy($"framed_ip").orderBy($"session_start")

    perSession
      .withColumn("next_start_same_ip", lead($"session_start", 1).over(wIp))
      .withColumn(
        "session_end",
        least(
          coalesce($"stop_ts", lit(null).cast("timestamp")),
          $"next_start_same_ip",
          ($"session_start".cast("long") + (Schemas.MaxSessionMillis / 1000)).cast("timestamp")
        )
      )
      // if everything was null (shouldn't happen) fall back to start + TTL
      .withColumn(
        "session_end",
        coalesce($"session_end",
          ($"session_start".cast("long") + (Schemas.MaxSessionMillis / 1000)).cast("timestamp"))
      )
      .select(
        $"acct_session_id", $"framed_ip", $"user_name",
        $"msisdn", $"imsi", $"apn", $"cell_id", $"rat_type",
        $"session_start", $"session_end"
      )
  }
}
