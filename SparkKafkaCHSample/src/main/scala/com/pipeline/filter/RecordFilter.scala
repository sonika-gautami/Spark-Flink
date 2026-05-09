package com.pipeline.filter

import com.typesafe.scalalogging.LazyLogging
import org.apache.spark.sql.{DataFrame, functions => F}

/**
 * Stage 1 — Filter invalid records.
 *
 * Philosophy: fail fast and loudly at the edge of the pipeline.
 * Every record that passes this stage is structurally valid and
 * temporally meaningful (not a time-traveller, not a fossil).
 *
 * We do NOT use exceptions for filtering — .filter() is a pure
 * predicate that Spark can push into Kafka fetch planning.
 *
 * Observability: dropped record counts are tracked via the
 * StreamingQueryListener (which sees per-batch input vs output row
 * counts). For finer-grained drop reason tracking, materialise
 * each failed predicate to a dead-letter Kafka topic (TODO in v2).
 */
object RecordFilter extends LazyLogging {

  // Allowed event types — add new types here, nowhere else.
  private val ValidEventTypes: Set[String] =
    Set("click", "purchase", "view", "add_to_cart", "remove_from_cart")

  // UUID v4 regex — cheap sanity check, not a full RFC 4122 parse.
  private val UuidRegex =
    "^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"

  /**
   * Apply all validity predicates.
   *
   * @param df Parsed (but raw) event DataFrame
   * @return Filtered DataFrame — only structurally and temporally valid rows
   */
  def apply(df: DataFrame): DataFrame = {
    val now = F.current_timestamp()

    df
      // ── Mandatory fields ──────────────────────────────────
      .filter(F.col("event_id").isNotNull)
      .filter(F.col("user_id").isNotNull)
      .filter(F.col("event_type").isNotNull)
      .filter(F.col("event_time").isNotNull)

      // ── Allowed event type ────────────────────────────────
      .filter(F.col("event_type").isin(ValidEventTypes.toSeq: _*))

      // ── Temporal bounds ───────────────────────────────────
      // Reject events from the future (allow 5s clock skew between producer nodes)
      .filter(F.col("event_time") <= now + F.expr("INTERVAL 5 SECONDS"))
      // Reject fossils older than 2 hours — they'd land past any reasonable watermark
      // and just bloat state store without ever contributing to a window.
      .filter(F.col("event_time") >= now - F.expr("INTERVAL 2 HOURS"))

      // ── User ID format ────────────────────────────────────
      .filter(F.col("user_id").rlike(UuidRegex))
  }
}
