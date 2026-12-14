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
package xolve.ignite

import groovy.transform.CompileStatic
import org.apache.ignite.Ignite
import org.apache.ignite.Ignition
import org.apache.ignite.configuration.DataRegionConfiguration
import org.apache.ignite.configuration.DataStorageConfiguration
import org.apache.ignite.configuration.IgniteConfiguration
import org.apache.ignite.logger.NullLogger
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder

import java.lang.management.ManagementFactory
import java.nio.file.Files
import java.nio.file.Path

/**
 * An Ignite cluster on this machine, for the demos: each server node in a JVM of its own, with this
 * JVM's class path and flags, and this JVM as a client node. Everything is on localhost and in memory.
 */
@CompileStatic
class LocalCluster implements AutoCloseable {
    static final int PORT = 48500

    final Ignite client
    private final List<Process> servers = []
    final Path work = Files.createTempDirectory('xolve-ignite')

    LocalCluster(int nodes, List<String> extraFlags = []) {
        def java = Path.of(System.getProperty('java.home'), 'bin', 'java').toString()
        Runtime.runtime.addShutdownHook(new Thread({ servers.each { it.destroy() } } as Runnable))
        (0..<nodes).each { int i ->
            def command = [java] + ManagementFactory.runtimeMXBean.inputArguments + extraFlags +
                    ['-cp', System.getProperty('java.class.path'), LocalCluster.name, "server$i".toString(), work.toString()]
            def p = new ProcessBuilder(command as List<String>).redirectErrorStream(true).redirectOutput(work.resolve("server${i}.log").toFile()).start()
            servers << p
        }
        long deadline = System.currentTimeMillis() + 60_000
        Ignition.clientMode = true
        client = Ignition.start(configuration('client', work))
        while (client.cluster().forServers().nodes().size() < nodes) {
            def dead = servers.findIndexOf { !it.alive }
            if (dead >= 0 || System.currentTimeMillis() > deadline) {
                close()
                throw new IllegalStateException("server ${dead >= 0 ? "$dead stopped" : 'nodes missing after 60 s'}, see $work")
            }
            Thread.sleep(100)
        }
    }

    static IgniteConfiguration configuration(String name, Path work, int port = PORT, int regionMb = 2048) {
        def finder = new TcpDiscoveryVmIpFinder(true)
        finder.setAddresses(["127.0.0.1:$port..${port + 9}".toString()])
        def discovery = new TcpDiscoverySpi()
        discovery.ipFinder = finder
        discovery.localPort = port
        discovery.localPortRange = 9
        def region = new DataRegionConfiguration()
        region.name = 'default'
        region.maxSize = regionMb * 1024L * 1024L
        def storage = new DataStorageConfiguration()
        storage.defaultDataRegionConfiguration = region
        def c = new IgniteConfiguration()
        c.igniteInstanceName = name
        c.localHost = '127.0.0.1'
        c.discoverySpi = discovery
        c.dataStorageConfiguration = storage
        c.workDirectory = work.resolve(name).toString()
        c.gridLogger = new NullLogger()
        // -Dxolve.ignite.configure=<a Consumer<IgniteConfiguration>>: the demo's SQL engines, on every node
        def more = System.getProperty('xolve.ignite.configure')
        if (more) ((java.util.function.Consumer<IgniteConfiguration>) Class.forName(more).getDeclaredConstructor().newInstance()).accept(c)
        c
    }

    /** a server node; it stops when the JVM that started it goes away */
    static void main(String[] args) {
        Ignition.start(configuration(args[0], Path.of(args[1])))
        while (System.in.read() != -1) { }
        Ignition.stopAll(true)
        System.exit(0)
    }

    void close() {
        client?.close()
        servers.each { it.outputStream.close() }
        servers.each { if (!it.waitFor(20, java.util.concurrent.TimeUnit.SECONDS)) it.destroyForcibly() }
        work.toFile().deleteDir()
    }
}
