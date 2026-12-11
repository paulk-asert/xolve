package org.apache.xolve.spark

import groovy.transform.CompileStatic
import org.apache.spark.SparkConf
import org.apache.spark.shuffle.BlockingShuffleManager
import org.apache.spark.shuffle.celeborn.SparkShuffleManager

/**
 * Celeborn's shuffle manager, as Spark 4.3 asks for it. Spark 4.3 splits shuffle managers into
 * blocking (materialized shuffles, the classic kind) and pipelined ones, and requires
 * {@code spark.shuffle.manager} to be a {@link BlockingShuffleManager}; Celeborn 0.7's manager was
 * written against Spark 4.0's {@code ShuffleManager}, which had the one method the new interface adds
 * ({@code shuffleBlockResolver}). So this declares the interface and changes nothing else. It is for
 * the demo only, until Celeborn supports Spark 4.3 itself.
 */
@CompileStatic
class CelebornShuffleManager extends SparkShuffleManager implements BlockingShuffleManager {
    CelebornShuffleManager(SparkConf conf, boolean isDriver) { super(conf, isDriver) }
}
