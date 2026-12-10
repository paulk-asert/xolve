package org.apache.xolve.codegen

import groovy.transform.CompileStatic
import org.codehaus.groovy.control.CompilationUnit
import org.codehaus.groovy.control.CompilerConfiguration
import org.codehaus.groovy.control.Phases
import org.codehaus.groovy.tools.GroovyClass

import java.util.concurrent.ConcurrentHashMap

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
    private static final Map<String, Class<?>> CACHE = new ConcurrentHashMap<>()
    /** time spent compiling kernel source in this process, and how many kernels (start-up measurements) */
    static final java.util.concurrent.atomic.AtomicLong compileNanos = new java.util.concurrent.atomic.AtomicLong()
    static final java.util.concurrent.atomic.AtomicInteger compiled = new java.util.concurrent.atomic.AtomicInteger()
    static boolean verbose = Boolean.getBoolean('xolve.printSource')
    /** -Dxolve.dumpDir=dir writes each kernel's source and class files there (javap, TornadoVM's tc tool) */
    static String dumpDir = System.getProperty('xolve.dumpDir')

    static Class<?> compile(GeneratedKernel kernel) {
        CACHE.computeIfAbsent(kernel.source) { String src ->
            long start = System.nanoTime()
            try {
                return compileSource(kernel, src)
            } finally {
                compileNanos.addAndGet(System.nanoTime() - start)
                compiled.incrementAndGet()
            }
        }
    }

    private static Class<?> compileSource(GeneratedKernel kernel, String src) {
        if (verbose) println "---- ${kernel.className} ----\n$src"
        def parent = KernelCompiler.classLoader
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
        new KernelClassLoader(parent, bytes).loadClass(kernel.className)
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
