package org.apache.spark.sql.execution.joins

import org.apache.spark.sql.types.DataType

/**
 * Xolve's view of a broadcast hash join's build side: every row of Spark's HashedRelation, by key
 * (rows with a NULL key never match, and the relation leaves them out), as Java values. In Spark's
 * own package because HashedRelation is package-private, as Gluten does for the same reason.
 */
object XolveBroadcastRows {
  /** every row's values, by column */
  def columns(broadcastValue: Any, types: Seq[DataType], value: Any => AnyRef): Array[Array[AnyRef]] = {
    val relation = broadcastValue.asInstanceOf[HashedRelation].asReadOnlyCopy()
    val columnTypes = types.toArray
    val out = Array.fill(columnTypes.length)(new scala.collection.mutable.ArrayBuffer[AnyRef]())
    val keys = try relation.keys() catch { case _: UnsupportedOperationException => Iterator.empty }
    keys.foreach { k =>
      relation.get(k).foreach { r =>
        var i = 0
        while (i < columnTypes.length) {
          out(i) += (if (r.isNullAt(i)) null else value(r.get(i, columnTypes(i))))
          i += 1
        }
      }
    }
    out.map(_.toArray)
  }
}
