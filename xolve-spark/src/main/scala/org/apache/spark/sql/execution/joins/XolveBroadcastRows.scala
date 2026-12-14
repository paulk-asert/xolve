/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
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
