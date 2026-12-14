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
package xolve

import xolve.codegen.GeneratedKernel
import xolve.codegen.KernelCompiler
import xolve.exec.CpuBackend
import xolve.io.SalesData
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Files
import java.nio.file.Path
import java.lang.ref.WeakReference
import java.util.concurrent.Callable
import java.util.concurrent.Executors

import static xolve.ops.HashAggregate.count
import static xolve.ops.HashAggregate.sum
import static org.junit.jupiter.api.Assertions.*

/** The on-disk kernel cache: a later "process" (the in-memory cache cleared) loads instead of compiling. */
class KernelCacheTest {
    @TempDir
    Path dir
    String saved

    @BeforeEach
    void setUp() {
        saved = KernelCompiler.cacheDir
        KernelCompiler.cacheDir = dir.resolve('kernels').toString()
        KernelCompiler.clearMemoryCache()
        if (!Files.exists(dir.resolve('sales'))) SalesData.write(dir.resolve('sales'), 20_000, 2)
    }

    @AfterEach
    void tearDown() {
        KernelCompiler.cacheDir = saved
        KernelCompiler.clearMemoryCache()
    }

    // a filter no other test uses, so its kernel is this test's own
    List<Map> run() {
        Query.parquet(dir.resolve('sales')).filter('price > 17.25 && qty != null')
                .project(region: 'region', v: 'price * qty * 1.5 + tax')
                .aggregate(['region'], sum('v'), count()).execute(new CpuBackend()).rows.sort { it.region }
    }

    List<Path> entries() { Files.list(dir.resolve('kernels')).withCloseable { it.filter { Files.isDirectory(it) }.toList() } }

    @Test
    void aLaterProcessLoadsTheKernelInsteadOfCompilingIt() {
        int compiled = KernelCompiler.compiled.get(), loaded = KernelCompiler.loadedFromDisk.get()
        def first = run()
        def written = entries()
        assertEquals(1, written.size())
        assertTrue(Files.exists(written[0].resolve('kernel.groovy')))
        assertTrue(Files.list(written[0]).withCloseable { s -> s.anyMatch { it.toString().endsWith('.class') } })
        assertEquals(loaded, KernelCompiler.loadedFromDisk.get())

        KernelCompiler.clearMemoryCache()                     // as a new process
        def second = run()
        assertEquals(loaded + 1, KernelCompiler.loadedFromDisk.get())
        assertEquals(first, second)
        assertEquals(1, entries().size())
        assertTrue(KernelCompiler.compiled.get() >= compiled + 2)   // counted as compiles in memory, served from disk
    }

    @Test
    void aDamagedEntryIsCompiledAgainAndReplaced() {
        def first = run()
        def entry = entries()[0]
        Files.list(entry).withCloseable { s -> s.filter { it.toString().endsWith('.class') }.forEach { Files.write(it, 'not a class' as byte[]) } }
        KernelCompiler.clearMemoryCache()
        int loaded = KernelCompiler.loadedFromDisk.get()
        assertEquals(first, run())                            // compiled, not loaded
        assertEquals(loaded, KernelCompiler.loadedFromDisk.get())
        KernelCompiler.clearMemoryCache()
        assertEquals(first, run())                            // and the rewritten entry loads
        assertEquals(loaded + 1, KernelCompiler.loadedFromDisk.get())
    }

    @Test
    void anEntryWhoseSourceDiffersIsNotLoaded() {
        def first = run()
        def entry = entries()[0]
        Files.writeString(entry.resolve('kernel.groovy'), Files.readString(entry.resolve('kernel.groovy')) + '\n// changed')
        KernelCompiler.clearMemoryCache()
        int loaded = KernelCompiler.loadedFromDisk.get()
        assertEquals(first, run())
        assertEquals(loaded, KernelCompiler.loadedFromDisk.get())
    }

    private static GeneratedKernel kernel(int i) {
        new GeneratedKernel(className: "Kept$i", source: "class Kept$i { static int plan() { $i } }".toString())
    }

    /** the least recently used kernel goes first, its class with it, and is compiled again if it is wanted */
    @Test
    void onlySoManyKernelsAreKept() {
        KernelCompiler.cacheDir = null
        int max = KernelCompiler.maxKernels
        KernelCompiler.maxKernels = 3
        try {
            def classes = (0..2).collect { KernelCompiler.compile(kernel(it)) }
            assertSame(classes[0], KernelCompiler.compile(kernel(0)))        // used again, so 1 is the oldest
            def gone = new WeakReference<Class>(classes[1])
            KernelCompiler.compile(kernel(3))
            assertEquals(3, KernelCompiler.kept())
            assertSame(classes[0], KernelCompiler.compile(kernel(0)))
            assertSame(classes[2], KernelCompiler.compile(kernel(2)))
            classes = null
            for (int i = 0; i < 50 && gone.get() != null; i++) { System.gc(); Thread.sleep(20) }
            assertNull(gone.get(), 'a kernel let go is still in memory')
            int compiled = KernelCompiler.compiled.get()
            assertEquals(1, KernelCompiler.compile(kernel(1)).getMethod('plan').invoke(null))
            assertEquals(compiled + 1, KernelCompiler.compiled.get())
        } finally {
            KernelCompiler.maxKernels = max
        }
    }

    /** many threads that want the same few kernels: each is compiled once, and all get the same class */
    @Test
    void aKernelIsCompiledOnceForAllWhoWaitForIt() {
        KernelCompiler.cacheDir = null
        int compiled = KernelCompiler.compiled.get()
        def pool = Executors.newFixedThreadPool(8)
        try {
            def found = (0..<80).collect { int i -> pool.submit({ KernelCompiler.compile(kernel(100 + i % 4)) } as Callable<Class>) }*.get()
            assertEquals(4, found.toSet().size())
            assertEquals(compiled + 4, KernelCompiler.compiled.get())
        } finally {
            pool.shutdown()
        }
    }

    @Test
    void theKeyDependsOnTheSource() {
        assertNotEquals(KernelCompiler.cacheKey('a'), KernelCompiler.cacheKey('b'))
        assertEquals(KernelCompiler.cacheKey('a'), KernelCompiler.cacheKey('a'))
    }
}
