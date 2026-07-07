package com.ntt.traffic

import org.apache.spark.sql.Column
import org.apache.spark.sql.functions._

/**
 * Dimension derivation from raw fields.
 *
 * ⚠️ The UA / URL parsing below is intentionally simple (regex) to keep the project
 * dependency-light. For production use a real library:
 *   - User-Agent: nl.basjes.parse.useragent:yauaa
 *   - URL categorization: a broadcast lookup table (dim_url_category) instead of the stub.
 * Replace the stubs; do not ship the regex version as-is.
 */
object Dimensions {

  /** host / fqdn from a URL or SNI. Under HTTPS you usually only have host/SNI, not full url. */
  def host(url: Column): Column =
    regexp_extract(coalesce(url, lit("")), "^(?:https?://)?([^/:?#]+)", 1)

  def fqdn(url: Column): Column = lower(host(url))

  /** Very rough UA -> browser. Replace with yauaa in production. */
  def browser(ua: Column): Column = {
    val u = coalesce(ua, lit(""))
    when(u.contains("Edg"),     lit("Edge"))
      .when(u.contains("Chrome"),  lit("Chrome"))
      .when(u.contains("Firefox"), lit("Firefox"))
      .when(u.contains("Safari"),  lit("Safari"))
      .otherwise(lit("Other"))
  }

  def os(ua: Column): Column = {
    val u = coalesce(ua, lit(""))
    when(u.contains("Android"), lit("Android"))
      .when(u.contains("iPhone") || u.contains("iOS"), lit("iOS"))
      .when(u.contains("Windows"), lit("Windows"))
      .when(u.contains("Mac OS"),  lit("macOS"))
      .when(u.contains("Linux"),   lit("Linux"))
      .otherwise(lit("Other"))
  }

  def deviceType(ua: Column): Column = {
    val u = coalesce(ua, lit(""))
    when(u.contains("Mobile") || u.contains("iPhone") || u.contains("Android"), lit("handset"))
      .when(u.contains("iPad") || u.contains("Tablet"), lit("tablet"))
      .otherwise(lit("other"))
  }

  /** http_status -> 2xx/4xx/5xx class (a low-cardinality quality dimension). */
  def httpClass(status: Column): Column =
    when(status.isNull, lit("none"))
      .otherwise(concat((status / 100).cast("int").cast("string"), lit("xx")))

  /**
   * RADIUS octet counters are 32-bit and wrap at 4GB; the high-order bits live in
   * Acct-Input/Output-Gigawords (RFC 2869). True bytes = gigawords * 2^32 + octets.
   * Use this if you ingest bytes from RADIUS rather than flow.
   */
  def trueBytes(octets: Column, gigawords: Column): Column =
    coalesce(gigawords, lit(0L)) * lit(4294967296L) + coalesce(octets, lit(0L))
}
