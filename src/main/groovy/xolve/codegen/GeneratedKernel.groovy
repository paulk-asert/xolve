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
package xolve.codegen

import groovy.transform.CompileStatic
import groovy.transform.TupleConstructor

/** Generated kernel source plus the meaning of each parameter, so backends can bind batches to it. */
@CompileStatic
@TupleConstructor
class GeneratedKernel {
    /** CONSTANT: data fixed for the whole query (a join's build side), sent to the device once */
    enum Role { IN_VALUES, IN_VALIDITY, OUT_VALUES, OUT_VALIDITY, MASK, META, PARTIAL_VALUES, PARTIAL_COUNTS, RESULT_VALUES, RESULT_COUNTS, CONSTANT }

    @CompileStatic
    @TupleConstructor
    static class Param {
        String name
        String type
        Role role
        /** input or output column name; null for MASK and META */
        String column
        /** for CONSTANT: the array itself */
        Object constant
        /** a vector column's values, several to a row */
        boolean vector

        String toString() { "$type $name" }
    }

    String className
    String source
    List<Param> params
    /** false when there are more parameters than TornadoVM's TaskN interfaces allow */
    boolean gpuCapable
    /** rough arithmetic work per row (see KernelGenerator#cost), for CPU/GPU placement */
    int costPerRow
    /** output name -> 'bool' (IntArray 0/1), 'float' or 'double' */
    Map<String, String> outputTypes
    /** needs fp64 on the device */
    boolean usesDouble
    /** rows each work item handles (8 for filter/project kernels) */
    int rowsPerItem = 8
    /** for fused aggregation: work items of the second (reduce) kernel; 0 if there is none */
    int reduceSlots = 0
    /**
     * the first function the kernel calls whose device result may differ from java.lang.Math in its
     * last bits (Functions.DRIFT_SENSITIVE), or null: a planner that promises the engine's results
     * exactly keeps such a kernel off the GPU unless drift is allowed
     */
    String drift
    /** it computes with a FLOAT constant nearer 0 than a device may tell from 0 (xolve.exec.TinyValues) */
    boolean tinyConstant
}
