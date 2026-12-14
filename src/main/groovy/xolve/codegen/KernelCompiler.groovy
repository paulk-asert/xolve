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

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.security.MessageDigest
import groovy.transform.CompileStatic
import org.codehaus.groovy.control.CompilationUnit
import org.codehaus.groovy.control.CompilerConfiguration
import org.codehaus.groovy.control.Phases
import org.codehaus.groovy.tools.GroovyClass

/**
 * Compiles generated kernel source with the Groovy compiler (the {@code @GpuKernel} transform
 * runs as part of it) and caches the classes by source text.
 * <p>
 * TornadoVM reads a kernel's bytecode through {@code kernelClass.classLoader.getResourceAsStream},
 * so classes defined straight from bytes would be invisible to it. {@link KernelClassLoader}
 * therefore serves the bytes it defined as {@code .class} resources too.
 */
@CompileStatic
class KernelCompiler {
    /**
     * -Dxolve.maxKernels=n: how many compiled kernels to keep in memory, the least recently used going first. One takes
     * about 30 KB, and a service whose queries all differ would otherwise keep every one it ever ran. A query that is
     * running has its own hold on its kernels.
     */
    static int maxKernels = Integer.getInteger('xolve.maxKernels', 1000)
    /** by source, in order of use; only for a thread that holds its lock */
    private static final Map<String, Entry> CACHE = new LinkedHashMap<String, Entry>(64, 0.75f, true) {
        protected boolean removeEldestEntry(Map.Entry<String, Entry> eldest) { size() > Math.max(1, KernelCompiler.maxKernels) }
    }

    /** a kernel's class, compiled by the first thread that asks; others that want the same one wait, and no others do */
    @CompileStatic
    private static class Entry {
        private Class<?> type

        synchronized Class<?> get(GeneratedKernel kernel) {
            if (type == null) type = timed(kernel)
            type
        }
    }

    /** time spent compiling kernel source in this process, and how many kernels (start-up measurements) */
    static final java.util.concurrent.atomic.AtomicLong compileNanos = new java.util.concurrent.atomic.AtomicLong()
    static final java.util.concurrent.atomic.AtomicInteger compiled = new java.util.concurrent.atomic.AtomicInteger()
    static boolean verbose = Boolean.getBoolean('xolve.printSource')
    /** -Dxolve.dumpDir=dir writes each kernel's source and class files there (javap, TornadoVM's tc tool) */
    static String dumpDir = System.getProperty('xolve.dumpDir')
    /**
     * -Dxolve.kernelCache=dir keeps compiled kernels on disk, so a later process loads a kernel
     * instead of compiling it (about a third of a one-query process's first query, DESIGN.md §5zd).
     */
    static String cacheDir = System.getProperty('xolve.kernelCache')
    /** kernels this process loaded from the on-disk cache */
    static final java.util.concurrent.atomic.AtomicInteger loadedFromDisk = new java.util.concurrent.atomic.AtomicInteger()

    /** forgets this process's compiled kernels (tests: the next query acts as a new process) */
    static void clearMemoryCache() { synchronized (CACHE) { CACHE.clear() } }

    /** how many compiled kernels are in memory */
    static int kept() { synchronized (CACHE) { CACHE.size() } }

    static Class<?> compile(GeneratedKernel kernel) {
        Entry entry
        synchronized (CACHE) {
            entry = CACHE.get(kernel.source)
            if (entry == null) CACHE.put(kernel.source, entry = new Entry())
        }
        entry.get(kernel)
    }

    private static Class<?> timed(GeneratedKernel kernel) {
        long start = System.nanoTime()
        try {
            return compileSource(kernel, kernel.source)
        } finally {
            compileNanos.addAndGet(System.nanoTime() - start)
            compiled.incrementAndGet()
        }
    }

    private static Class<?> compileSource(GeneratedKernel kernel, String src) {
        if (verbose) println "---- ${kernel.className} ----\n$src"
        def parent = KernelCompiler.classLoader
        Path entry = cacheDir ? Path.of(cacheDir).resolve(cacheKey(src)) : null
        if (entry != null) {
            def bytes = DiskCache.read(entry, src)
            if (bytes != null) {
                try {
                    def c = new KernelClassLoader(parent, bytes).loadClass(kernel.className)
                    loadedFromDisk.incrementAndGet()
                    return c
                } catch (LinkageError | ClassNotFoundException ignored) {
                    // a damaged or foreign entry: compile, and write it again
                }
            }
        }
        def config = new CompilerConfiguration()
        def gcl = new GroovyClassLoader(parent, config)
        def unit = new CompilationUnit(config, null, gcl)
        unit.addSource(kernel.className + '.groovy', src)
        unit.compile(Phases.CLASS_GENERATION)
        Map<String, byte[]> bytes = [:]
        for (GroovyClass gc : (List<GroovyClass>) unit.classes) bytes[gc.name] = gc.bytes
        if (dumpDir) {
            def dir = new File(dumpDir)
            dir.mkdirs()
            new File(dir, kernel.className + '.groovy').text = src
            bytes.each { String n, byte[] b -> new File(dir, n + '.class').bytes = b }
        }
        if (entry != null) DiskCache.write(entry, src, bytes)
        new KernelClassLoader(parent, bytes).loadClass(kernel.className)
    }

    /**
     * What a kernel's bytecode depends on: its source, the Groovy compiler and the {@code @GpuKernel}
     * transform that rewrites it. A new Groovy or a changed transform misses the cache.
     */
    static String cacheKey(String src) {
        def md = MessageDigest.getInstance('SHA-256')
        md.update(src.getBytes('UTF-8'))
        md.update(GroovySystem.version.getBytes('UTF-8'))
        md.update(TRANSFORM_DIGEST)
        md.digest().encodeHex().toString()
    }

    private static final byte[] TRANSFORM_DIGEST = transformDigest()

    private static byte[] transformDigest() {
        def md = MessageDigest.getInstance('SHA-256')
        ['gpukernel/GpuKernelTransform.class', 'gpukernel/GpuKernel.class'].each { String r ->
            KernelCompiler.classLoader.getResourceAsStream(r)?.withCloseable { InputStream in -> md.update(in.bytes) }
        }
        md.digest()
    }

    /**
     * An entry is a directory named by the key, holding the kernel's source and class files. It is
     * written to a temporary directory and renamed into place, so another process sees all of it or
     * none; it is read only if its source is exactly the kernel's (a key collision can't load the
     * wrong kernel).
     */
    @CompileStatic
    static class DiskCache {
        static Map<String, byte[]> read(Path entry, String src) {
            try {
                def source = entry.resolve('kernel.groovy')
                if (!Files.isRegularFile(source) || Files.readString(source) != src) return null
                Map<String, byte[]> bytes = [:]
                Files.list(entry).withCloseable { stream ->
                    stream.filter { Path p -> p.fileName.toString().endsWith('.class') }.forEach { Path p ->
                        bytes[p.fileName.toString()[0..-7]] = Files.readAllBytes(p)
                    }
                }
                bytes ?: null
            } catch (IOException ignored) {
                null
            }
        }

        static void write(Path entry, String src, Map<String, byte[]> bytes) {
            try {
                Files.createDirectories(entry.parent)
                Path tmp = Files.createTempDirectory(entry.parent, entry.fileName.toString() + '.')
                bytes.each { String name, byte[] b -> Files.write(tmp.resolve(name + '.class'), b) }
                Files.writeString(tmp.resolve('kernel.groovy'), src)    // last: an entry with its source is complete
                // we compiled, so an entry already there didn't read back: replace it
                if (Files.exists(entry)) entry.toFile().deleteDir()
                try {
                    Files.move(tmp, entry, StandardCopyOption.ATOMIC_MOVE)
                } catch (IOException ignored) {
                    // another process got there first, or an old entry is in the way: keep theirs
                    tmp.toFile().deleteDir()
                }
            } catch (IOException ignored) {
                // the cache is an optimisation: a read-only or full disk just means compiling next time
            }
        }
    }

    @CompileStatic
    static class KernelClassLoader extends ClassLoader {
        private final Map<String, byte[]> classes

        KernelClassLoader(ClassLoader parent, Map<String, byte[]> classes) {
            super(parent)
            this.classes = classes
        }

        protected Class<?> findClass(String name) {
            byte[] b = classes[name]
            if (b == null) throw new ClassNotFoundException(name)
            defineClass(name, b, 0, b.length)
        }

        InputStream getResourceAsStream(String name) {
            if (name.endsWith('.class')) {
                byte[] b = classes[name[0..-7].replace('/', '.')]
                if (b != null) return new ByteArrayInputStream(b)
            }
            super.getResourceAsStream(name)
        }
    }
}
