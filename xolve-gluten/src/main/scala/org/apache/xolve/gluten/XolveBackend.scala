package org.apache.xolve.gluten

import org.apache.gluten.backend.Backend
import org.apache.gluten.extension.columnar.cost.LongCoster
import org.apache.gluten.extension.columnar.transition.{Convention, InsertTransitions, RemoveTransitions}
import org.apache.spark.SparkContext
import org.apache.spark.api.plugin.PluginContext
import org.apache.gluten.extension.injector.Injector
import org.apache.xolve.spark.XolveOverrides

/**
 * Xolve as an Apache Gluten backend. Gluten finds it through
 * `META-INF/gluten-components/org.apache.xolve.gluten.XolveBackend`, starts it with Spark's driver
 * and executors (`spark.plugins=org.apache.gluten.GlutenPlugin`), and calls `injectRules` so the
 * backend can offload what it can run.
 *
 * Velox, ClickHouse and Bolt are `SubstraitBackend`s: Gluten turns Spark plans into Substrait and
 * hands them to native code over JNI. Xolve is a JVM engine, so it is a plain `Backend` and offloads
 * directly: its rule replaces Project/Filter (over a Parquet scan, the scan too) with Xolve's
 * columnar nodes, which produce Arrow-backed batches, and Gluten's transition rules connect them
 * to the rest of the plan.
 */
class XolveBackend extends Backend {
  override def name(): String = "xolve"

  override def info(): Map[String, String] = Map(
    "Backend" -> "Xolve",
    "Engine" -> "generated Groovy kernels on Arrow buffers shared with TornadoVM (GPU or CPU)",
    "Plan input" -> "Spark physical plan (no Substrait)")

  override def costers(): Seq[LongCoster] = Seq(XolveCoster)

  // Gluten registers row/batch types (and so their transitions) lazily; its native backends do
  // Spark's own here, at start-up. Xolve's nodes produce Spark's columnar batches (Arrow-backed
  // ColumnVectors), so Spark's types and transitions are all it needs.
  override def onDriverStart(sc: SparkContext, pc: PluginContext): Unit = Convention.ensureSparkRowAndBatchTypesRegistered()

  override def onExecutorStart(pc: PluginContext): Unit = Convention.ensureSparkRowAndBatchTypesRegistered()

  /**
   * Gluten applies its rules after Spark has put row/columnar transitions into the plan. As Gluten's
   * own backends do, the transitions are removed first, so Xolve's rule sees Project and Filter
   * directly over the scan, and put back afterwards for the batch type Xolve's nodes produce:
   * Spark's own columnar batches (Arrow-backed ColumnVectors).
   */
  override def injectRules(injector: Injector): Unit = {
    val legacy = injector.gluten.legacy
    legacy.injectPreTransform(_ => RemoveTransitions)
    legacy.injectTransform(call => XolveOverrides(call.session))
    legacy.injectPostTransform(call => InsertTransitions.create(call.outputsColumnar, Convention.BatchType.VanillaBatchType))
  }
}
