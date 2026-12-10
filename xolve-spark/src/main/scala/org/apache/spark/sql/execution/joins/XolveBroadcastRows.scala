package org.apache.spark.sql.execution.joins

import org.apache.spark.sql.types.DataType

/**
 * Xolve's view of a broadcast hash join's build side: every row of Spark's HashedRelation, by key
 * (rows with a NULL key never match, and the relation leaves them out), as Java values. In Spark's
 * own package because HashedRelation is package-private, as Gluten does for the same reason.
 */
object XolveBroadcastRows {
  def rows(broadcastValue: Any, types: Seq[DataType], value: Any => AnyRef): java.util.List[Array[AnyRef]] = {
    val relation = broadcastValue.asInstanceOf[HashedRelation].asReadOnlyCopy()
    val out = new java.util.ArrayList[Array[AnyRef]]()
    val keys = try relation.keys() catch { case _: UnsupportedOperationException => Iterator.empty }
    keys.foreach { k =>
      relation.get(k).foreach { r =>
        out.add(types.indices.map { i => if (r.isNullAt(i)) null else value(r.get(i, types(i))) }.toArray)
      }
    }
    out
  }
}
