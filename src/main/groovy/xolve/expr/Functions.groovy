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
package xolve.expr

import groovy.transform.CompileStatic

/**
 * Scalar function registry: the counterpart of Velox's vectorized function packages. A function
 * is a name, an arity and a template for the kernel source; {@code TornadoMath} is used because
 * it compiles to device intrinsics on the GPU and to {@code java.lang.Math} on the CPU.
 * <p>
 * Dialects (Velox has Presto and Spark flavours) would be alternative registries here.
 */
@CompileStatic
class Functions {
    /** name -> [arity, template with $0, $1... placeholders] */
    private static final Map<String, List> REGISTRY = [
            sqrt    : [1, 'TornadoMath.sqrt($0)'],
            abs     : [1, 'TornadoMath.abs($0)'],
            exp     : [1, 'TornadoMath.exp($0)'],
            ln      : [1, 'TornadoMath.log($0)'],
            log     : [1, 'TornadoMath.log($0)'],
            floor   : [1, 'TornadoMath.floor($0)'],
            ceil    : [1, 'TornadoMath.ceil($0)'],
            sin     : [1, 'TornadoMath.sin($0)'],
            cos     : [1, 'TornadoMath.cos($0)'],
            tanh    : [1, 'TornadoMath.tanh($0)'],
            pow     : [2, 'TornadoMath.pow($0, $1)'],
            least   : [2, 'TornadoMath.min($0, $1)'],
            greatest: [2, 'TornadoMath.max($0, $1)'],
            tan     : [1, 'TornadoMath.tan($0)'],
            asin    : [1, 'TornadoMath.asin($0)'],
            acos    : [1, 'TornadoMath.acos($0)'],
            atan    : [1, 'TornadoMath.atan($0)'],
            sign    : [1, 'TornadoMath.signum($0)'],
            // the JVM's only: a kernel that calls it runs on the CPU
            round   : [2, 'xolve.expr.Rounding.round($0, $1)'],
            trunc   : [2, 'xolve.expr.HostMath.trunc($0, $1)'],
            mod     : [2, 'xolve.expr.HostMath.mod($0, $1)'],
            quotient: [2, 'xolve.expr.HostMath.quotient($0, $1)'],     // of whole numbers only
            log10   : [1, 'xolve.expr.HostMath.log10($0)'],
            logbase : [2, 'xolve.expr.HostMath.log($0, $1)'],
            atan2   : [2, 'xolve.expr.HostMath.atan2($0, $1)'],
    ] as Map<String, List>

    static boolean has(String name) { REGISTRY.containsKey(name) }

    /**
     * Functions whose device implementation need not match java.lang.Math bit for bit (measured
     * up to 23 ulp on CUDA by flink-jitsql). Fine in a projection, but in a filter they can change
     * which rows are selected, so engine adapters keep such filters off the device.
     */
    static final Set<String> DRIFT_SENSITIVE = ['exp', 'ln', 'log', 'pow', 'sin', 'cos', 'tan', 'asin', 'acos', 'atan', 'tanh'] as Set

    /** whether a kernel's source calls something a device hasn't got */
    static boolean hostOnly(String source) { source.contains('xolve.expr.Rounding.') || source.contains('xolve.expr.HostMath.') }

    static void register(String name, int arity, String template) {
        REGISTRY[name] = [arity, template]
    }

    static String render(String name, List<String> args) {
        def entry = REGISTRY[name]
        if (entry == null) throw new UnsupportedOperationException("No kernel function '$name'")
        if (args.size() != (int) entry[0]) throw new IllegalArgumentException("$name takes ${entry[0]} argument(s)")
        String out = (String) entry[1]
        args.eachWithIndex { String a, int i -> out = out.replace('$' + i, a) }
        out
    }
}
