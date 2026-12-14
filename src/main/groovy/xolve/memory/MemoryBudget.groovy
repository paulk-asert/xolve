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
package xolve.memory

import groovy.transform.CompileStatic

/**
 * How much memory one query may use, as Velox gives each query a memory pool with a capacity:
 * Arrow's allocators count every buffer an operator allocates against it, and a join's build side
 * is charged for its table. Past it, the query is refused with {@link MemoryBudgetExceeded}, which
 * says which operator asked and where the memory went, rather than the machine running out.
 * <p>
 * {@code Query.memory('2g')} sets a query's budget; {@code -Dxolve.memory=2g} the default, which
 * is otherwise half the machine's physical memory.
 */
@CompileStatic
class MemoryBudget {
    /** the budget of a query that sets none */
    static final long DEFAULT = defaultBudget()

    private static long defaultBudget() {
        String set = System.getProperty('xolve.memory')
        if (set) return parse(set)
        def os = java.lang.management.ManagementFactory.operatingSystemMXBean
        long physical = os instanceof com.sun.management.OperatingSystemMXBean ? ((com.sun.management.OperatingSystemMXBean) os).totalMemorySize : 0L
        physical > 0 ? physical.intdiv(2) as long : Long.MAX_VALUE
    }

    /** bytes from a number, or a string such as 512m, 2g, 64k, 1048576 (case ignored) */
    static long parse(Object budget) {
        if (budget instanceof Number) return ((Number) budget).longValue()
        String s = budget.toString().trim().toLowerCase()
        def m = s =~ /^(\d+(?:\.\d+)?)\s*([kmgt]?)b?$/
        if (!m.matches()) throw new IllegalArgumentException("memory budget '$budget': give bytes, or a number with k, m, g or t")
        double n = Double.parseDouble(m.group(1))
        int shift = ['': 0, k: 10, m: 20, g: 30, t: 40][m.group(2)] as int
        long bytes = (long) (n * (1L << shift))
        if (bytes <= 0) throw new IllegalArgumentException("memory budget '$budget' must be positive")
        bytes
    }

    static String format(long bytes) {
        if (bytes == Long.MAX_VALUE) return 'unlimited'
        bytes >= (1L << 30) ? String.format('%.1f GB', bytes / (double) (1L << 30))
                : bytes >= (1L << 20) ? String.format('%.1f MB', bytes / (double) (1L << 20))
                : String.format('%.1f KB', bytes / 1024d)
    }
}
