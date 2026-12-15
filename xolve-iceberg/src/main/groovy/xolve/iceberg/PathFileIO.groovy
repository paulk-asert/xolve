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
package xolve.iceberg

import groovy.transform.CompileStatic
import org.apache.iceberg.exceptions.AlreadyExistsException
import org.apache.iceberg.exceptions.NotFoundException
import org.apache.iceberg.io.FileIO
import org.apache.iceberg.io.InputFile
import org.apache.iceberg.io.OutputFile
import org.apache.iceberg.io.PositionOutputStream
import org.apache.iceberg.io.SeekableInputStream
import org.apache.iceberg.io.StorageCredential
import org.apache.iceberg.io.SupportsStorageCredentials
import xolve.io.XolvePaths

import java.nio.ByteBuffer
import java.nio.channels.SeekableByteChannel
import java.nio.file.FileSystem
import java.nio.file.Files
import java.nio.file.NoSuchFileException
import java.nio.file.Path
import java.nio.file.spi.FileSystemProvider
import java.util.function.Supplier

/**
 * Iceberg's files as java.nio.file.Paths, so that a table's metadata is read (and written) as Xolve reads its data: on
 * the local disk, or on an object store by xolve-opendal, with no store's SDK on the class path.
 * <p>
 * A catalog can hand out credentials for one table's files, which last an hour or so. Those for S3 make a file system of
 * the table's own, which asks for new ones before they expire ({@link #renewal}). Where the catalog gives none, a path
 * is as it is for the rest of Xolve, with the credentials found there.
 */
@CompileStatic
class PathFileIO implements FileIO, SupportsStorageCredentials {
    private Map<String, String> properties = [:]
    private List<StorageCredential> credentials = []
    /** file systems with credentials of their own, by bucket and the prefix the credentials are for */
    private final transient Map<String, FileSystem> systems = [:]
    /** this table's FileIO with new credentials: {@link IcebergCatalog} loads the table again */
    transient Supplier<PathFileIO> renewal

    void initialize(Map<String, String> properties) { this.properties = new LinkedHashMap<>(properties) }

    Map<String, String> properties() { properties }

    void setCredentials(List<StorageCredential> credentials) { this.credentials = new ArrayList<>(credentials) }

    List<StorageCredential> credentials() { credentials }

    /** the credential for a place: the one with the longest prefix of it, or null */
    private StorageCredential credential(String location) {
        credentials.findAll { location.startsWith(it.prefix()) || location + '/' == it.prefix() }.max { it.prefix().length() }
    }

    /** what the catalog says of a place: the table's settings, and those of the credential for it */
    private Map<String, String> settings(String location) {
        def c = credential(location)
        c == null ? properties : (Map<String, String>) (properties + c.config())
    }

    /** the names Iceberg gives a store's keys: S3's, GCS's and Azure's */
    private static final List<String> KEYS = ['s3.access-key-id', 's3.session-token', 'gcs.oauth2.token', 'adls.sas-token', 'adls.auth.shared-key']

    /** whether the catalog gave keys for the table's files, of any store */
    private boolean vended() {
        def has = { Map<String, String> c -> c.keySet().any { String k -> KEYS.any { k.startsWith(it) } } }
        credentials.any { has(it.config()) } || has(properties)
    }

    /** a file of the table's, where its metadata says it is */
    Path path(String location) {
        String at = location.replaceFirst('^s3[an]://', 's3://')
        boolean keyed = at.startsWith('s3://') && settings(at)['s3.access-key-id']
        // A table says where its files are. Where the catalog gave keys for it, a file they aren't for, on any store or
        // the local disk, mustn't be read with whatever this machine can read: whoever wrote the table's metadata would read that
        if (!keyed && vended()) {
            throw new org.apache.iceberg.exceptions.ForbiddenException('the catalog gave keys for %s, and none for %s', credentials*.prefix().join(', ') ?: 'the table', location)
        }
        if (location.startsWith('/')) return Path.of(location)
        // as it is written: Iceberg's locations aren't escaped, as a URI would be
        if (location.startsWith('file:')) return Path.of(location.replaceFirst('^file:(//)?', ''))
        if (!keyed) return XolvePaths.of(at)
        // not a URI: a key can have characters that one would have to escape
        int slash = at.indexOf('/', 5)
        String bucket = slash < 0 ? at.substring(5) : at.substring(5, slash), key = slash < 0 ? '/' : at.substring(slash)
        String prefix = credential(at)?.prefix() ?: ''
        FileSystem fs
        synchronized (systems) {
            fs = systems["$bucket $prefix".toString()]
            if (fs == null) systems["$bucket $prefix".toString()] = fs = open(bucket, at)
        }
        fs.getPath(key)
    }

    private FileSystem open(String bucket, String location) {
        Map<String, Object> env = s3(settings(location))
        env['xolve.private'] = true
        env['xolve.renew'] = ({
            def again = renewal?.get()
            if (again == null) throw new IllegalStateException("the credentials for $location expire, and nothing renews them")
            s3(again.settings(location))
        } as Supplier<Map<String, ?>>)
        provider('s3').newFileSystem(URI.create("s3://$bucket/"), env)
    }

    /** Iceberg's names for S3's settings, as OpenDAL's. Only these are used, and no credentials found in the environment */
    static Map<String, Object> s3(Map<String, String> c) {
        Map<String, Object> env = [
                access_key_id: c['s3.access-key-id'], secret_access_key: c['s3.secret-access-key'], session_token: c['s3.session-token'],
                endpoint: c['s3.endpoint'], region: c['client.region'] ?: c['s3.region'] ?: 'us-east-1',
                disable_config_load: 'true', disable_ec2_metadata: 'true'] as Map<String, Object>
        // OpenDAL puts the bucket in the path unless told otherwise; AWS wants it in the host's name
        if (c['s3.endpoint'] == null && c['s3.path-style-access'] != 'true') env.enable_virtual_host_style = 'true'
        if (c['s3.session-token-expires-at-ms']) env['xolve.expires'] = Long.parseLong(c['s3.session-token-expires-at-ms'])
        env.findAll { it.value != null } as Map<String, Object>
    }

    private static FileSystemProvider provider(String scheme) {
        def all = FileSystemProvider.installedProviders() + ServiceLoader.load(FileSystemProvider, Thread.currentThread().contextClassLoader).toList()
        def found = all.find { it.scheme == scheme }
        if (found == null) throw new IllegalStateException("nothing here reads $scheme:// (xolve-opendal does: put it on the class path)")
        found
    }

    InputFile newInputFile(String location) { new In(location, path(location)) }

    OutputFile newOutputFile(String location) { new Out(location, path(location)) }

    void deleteFile(String location) {
        try {
            Files.delete(path(location))
        } catch (NoSuchFileException ignored) {
            // gone already
        } catch (IOException e) {
            throw new UncheckedIOException(e)
        }
    }

    void close() {
        synchronized (systems) {
            systems.values().each { it.close() }
            systems.clear()
        }
    }

    @CompileStatic
    private static class In implements InputFile {
        private final String location
        private final Path path
        private long length = -1L

        In(String location, Path path) {
            this.location = location
            this.path = path
        }

        String location() { location }

        boolean exists() { Files.exists(path) }

        long getLength() {
            if (length < 0L) {
                try {
                    length = Files.size(path)
                } catch (IOException e) {
                    throw failed(e)
                }
            }
            length
        }

        SeekableInputStream newStream() {
            try {
                return new Reading(Files.newByteChannel(path))
            } catch (IOException e) {
                throw failed(e)
            }
        }

        private RuntimeException failed(IOException e) {
            e instanceof NoSuchFileException ? new NotFoundException(e, '%s', location) : new UncheckedIOException(e)
        }

        String toString() { location }
    }

    @CompileStatic
    private static class Reading extends SeekableInputStream {
        private final SeekableByteChannel channel

        Reading(SeekableByteChannel channel) { this.channel = channel }

        long getPos() { channel.position() }

        void seek(long at) { channel.position(at) }

        int read() {
            def one = ByteBuffer.allocate(1)
            channel.read(one) == 1 ? one.get(0) & 0xff : -1
        }

        int read(byte[] b, int from, int n) { n == 0 ? 0 : channel.read(ByteBuffer.wrap(b, from, n)) }

        void close() { channel.close() }
    }

    @CompileStatic
    private static class Out implements OutputFile {
        private final String location
        private final Path path

        Out(String location, Path path) {
            this.location = location
            this.path = path
        }

        String location() { location }

        PositionOutputStream create() {
            if (Files.exists(path)) throw new AlreadyExistsException('%s', location)
            createOrOverwrite()
        }

        PositionOutputStream createOrOverwrite() {
            try {
                // on an object store, directories are only names
                if (XolvePaths.isLocal(path)) Files.createDirectories(path.parent)
                return new Writing(Files.newOutputStream(path))
            } catch (IOException e) {
                throw new UncheckedIOException(e)
            }
        }

        InputFile toInputFile() { new In(location, path) }

        String toString() { location }
    }

    @CompileStatic
    private static class Writing extends PositionOutputStream {
        private final OutputStream out
        private long at
        private boolean closed

        Writing(OutputStream out) { this.out = new BufferedOutputStream(out, 1 << 16) }

        long getPos() { at }

        void write(int b) {
            out.write(b)
            at++
        }

        void write(byte[] b, int from, int n) {
            out.write(b, from, n)
            at += n
        }

        void flush() { out.flush() }

        void close() {
            if (closed) return
            closed = true
            out.close()
        }
    }
}
