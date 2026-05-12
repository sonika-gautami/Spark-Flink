package com.aqe.metrics

import com.typesafe.scalalogging.LazyLogging
import org.apache.spark.sql.streaming.StreamingQueryListener
import org.apache.spark.sql.streaming.StreamingQueryListener.{
  QueryProgressEvent,
  QueryStartedEvent,
  QueryTerminatedEvent,
}

/**
 * AQEStreamingListener — bridges Spark's streaming progress events to
 * Prometheus metrics defined in DemoMetricsRegistry.
 *
 * Register BEFORE starting any streaming queries:
 *   spark.streams.addListener(new AQEStreamingListener())
 */
class AQEStreamingListener extends StreamingQueryListener with LazyLogging {

  override def onQueryStarted(event: QueryStartedEvent): Unit =
    logger.info(s"[Streaming] Query started — name=${event.name} id=${event.id}")

  override def onQueryProgress(event: QueryProgressEvent): Unit = {
    val p     = event.progress
    val query = Option(p.name).filter(_.nonEmpty).getOrElse(p.id.toString)

    DemoMetricsRegistry.streamingInputRows.labels(query).set(p.numInputRows.toDouble)
    DemoMetricsRegistry.streamingBatchDurationMs.labels(query).set(p.batchDuration.toDouble)
    DemoMetricsRegistry.streamingBatchesTotal.labels(query).inc()

    logger.info(
      s"[Streaming] query=$query batchId=${p.batchId} " +
        s"inputRows=${p.numInputRows} batchMs=${p.batchDuration} " +
        s"inputRate=${p.inputRowsPerSecond.toLong}/s"
    )
  }

  override def onQueryTerminated(event: QueryTerminatedEvent): Unit =
    event.exception match {
      case Some(ex) =>
        logger.error(s"[Streaming] Query TERMINATED with error: id=${event.id} error=$ex")
        DemoMetricsRegistry.streamingErrorsTotal.labels(event.id.toString).inc()
      case None =>
        logger.info(s"[Streaming] Query terminated cleanly: id=${event.id}")
    }
}
