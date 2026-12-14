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
package xolve.gluten

import org.apache.gluten.extension.columnar.cost.{LongCostModel, LongCoster}
import org.apache.gluten.extension.columnar.transition.{ColumnarToColumnarLike, ColumnarToRowLike, RowToColumnarLike}
import org.apache.spark.sql.execution.SparkPlan
import xolve.spark.{XolveCalcExec, XolveScanExec}

/**
 * Xolve's costs for Gluten's (legacy) cost model, which Gluten uses to choose between plans and
 * transitions: Xolve's nodes are cheap, transitions cost what Gluten's own legacy coster charges,
 * and anything left in vanilla Spark is expensive, so Gluten offloads as much as it can.
 * Registering a coster also registers the "legacy" cost model kind itself: Gluten's native
 * backends do it through their LegacyCoster, which a JVM backend without gluten-substrait lacks.
 */
object XolveCoster extends LongCoster {
  override def kind(): LongCostModel.Kind = LongCostModel.Legacy

  override def selfCostOf(node: SparkPlan): Option[Long] = Some(node match {
    case _: XolveScanExec | _: XolveCalcExec => 10L
    case ColumnarToRowLike(_) => 10L
    case RowToColumnarLike(_) => 10L
    case ColumnarToColumnarLike(_) => 5L
    case _ => 1000L
  })
}
