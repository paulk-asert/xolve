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
package xolve.opendal

import groovy.transform.CompileStatic
import org.apache.opendal.AsyncOperator
import org.apache.opendal.Entry
import org.apache.opendal.Metadata
import org.apache.opendal.OpenDALException
import org.apache.opendal.layer.RetryLayer

import java.nio.channels.Channels
import java.nio.channels.SeekableByteChannel
import java.nio.file.*
import java.nio.file.attribute.*
import java.nio.file.spi.FileSystemProvider
import java.util.concurrent.ConcurrentHashMap

/**
 * Apache OpenDAL services as java.nio.file file systems, so that object stores work wherever Java
 * takes a Path: {@code Path.of(URI.create("s3://bucket/sales/"))}. One provider per URI scheme
 * (s3, gs, azblob, memory, opendalfs), one file system per bucket (container...), one OpenDAL
 * operator per file system, with OpenDAL's retry layer.
 * <p>
 * Configuration, lowest precedence first: what the URI says (the bucket), system properties
 * {@code xolve.opendal.<scheme>.<key>} (for S3, say, {@code xolve.opendal.s3.endpoint}), and the env
 * map of {@code FileSystems.newFileSystem(uri, env)}. The keys are OpenDAL's service options;
 * credentials can also come from where OpenDAL itself looks (for S3: the AWS environment variables
 * and profiles).
 * <p>
 * Three more keys of the env map are Xolve's own, for credentials made for one table, as Iceberg catalogs hand them out:
 * {@link #PRIVATE}, {@link #EXPIRES} and {@link #RENEW}.
 * <p>
 * Reads: a channel's positioned reads are ranged reads (Parquet reads a column chunk in one), with
 * small reads rounded up to {@code xolve.opendal.readAhead} bytes (default 4 MB). Writes stream to
 * one object. Directories are prefixes.
 */
@CompileStatic
abstract class OpenDalFileSystemProvider extends FileSystemProvider {
    /** true: a file system of the caller's own, with its own configuration. No URI leads to it, and a bucket can have any number */
    static final String PRIVATE = 'xolve.private'
    /** when the credentials expire, in milliseconds since 1970 */
    static final String EXPIRES = 'xolve.expires'
    /** a {@code Supplier<Map<String, ?>>} of the configuration with new credentials, and when those expire */
    static final String RENEW = 'xolve.renew'

    private final Map<String, OpenDalFileSystem> systems = new ConcurrentHashMap<>()

    /** OpenDAL's name for the service */
    abstract String service()

    /** what a URI's authority means to the service */
    abstract Map<String, String> fromAuthority(String authority)

    Map<String, String> config(String authority, Map<String, ?> env) {
        Map<String, String> c = new LinkedHashMap<>(fromAuthority(authority))
        String prefix = "xolve.opendal.${scheme}.".toString()
        System.properties.each { k, v -> if (k.toString().startsWith(prefix)) c[k.toString().substring(prefix.length())] = v.toString() }
        env?.each { k, v -> if (v != null && !k.startsWith('xolve.')) c[k] = v.toString() }
        c
    }

    FileSystem newFileSystem(URI uri, Map<String, ?> env) {
        String authority = uri.authority ?: ''
        if (env?.get(PRIVATE) == true) return new OpenDalFileSystem(this, authority, env)
        if (systems.containsKey(authority)) throw new FileSystemAlreadyExistsException(uri.toString())
        create(authority, env)
    }

    private synchronized OpenDalFileSystem create(String authority, Map<String, ?> env) {
        def existing = systems[authority]
        if (existing != null) return existing
        def fs = new OpenDalFileSystem(this, authority, env)
        systems[authority] = fs
        fs
    }

    AsyncOperator operator(String authority, Map<String, ?> env) {
        AsyncOperator.of(service(), config(authority, env)).layer(RetryLayer.builder().build())
    }

    void forget(String authority) { systems.remove(authority) }

    FileSystem getFileSystem(URI uri) {
        def fs = systems[uri.authority ?: '']
        if (fs == null) throw new FileSystemNotFoundException(uri.toString())
        fs
    }

    /** the path, creating the bucket's file system with the default configuration if needed */
    Path getPath(URI uri) {
        String authority = uri.authority ?: ''
        def fs = systems[authority] ?: create(authority, [:])
        fs.getPath(uri.path ?: '/')
    }

    private static OpenDalPath dal(Path p) {
        if (!(p instanceof OpenDalPath)) throw new ProviderMismatchException(p.toString())
        (OpenDalPath) p.toAbsolutePath()
    }

    private static IOException io(OpenDalPath p, OpenDALException e) {
        switch (e.code) {
            case OpenDALException.Code.NotFound: return new NoSuchFileException(p.toString())
            case OpenDALException.Code.AlreadyExists: return new FileAlreadyExistsException(p.toString())
            case OpenDALException.Code.PermissionDenied: return new AccessDeniedException(p.toString(), null, e.message)
            default: return new IOException("${p.toUri()}: ${e.message}", e)
        }
    }

    /** the object's (or the prefix's) metadata */
    Metadata stat(OpenDalPath p) {
        if (p.key().isEmpty()) return null   // the root: a directory
        try {
            return p.fs.operator.stat(p.key())
        } catch (OpenDALException e) {
            if (e.code != OpenDALException.Code.NotFound) throw io(p, e)
        }
        try {
            return p.fs.operator.stat(p.dirKey())
        } catch (OpenDALException e) {
            throw io(p, e)
        }
    }

    SeekableByteChannel newByteChannel(Path path, Set<? extends OpenOption> options, FileAttribute<?>... attrs) {
        def p = dal(path)
        if (options.contains(StandardOpenOption.WRITE) || options.contains(StandardOpenOption.APPEND)) {
            if (options.contains(StandardOpenOption.APPEND)) throw new UnsupportedOperationException('appending to an object')
            return new OpenDalChannels.Write(p)
        }
        def m = stat(p)
        if (m == null || m.mode == Metadata.EntryMode.DIR) throw new IOException("${p.toUri()} is a directory")
        new OpenDalChannels.Read(p, m.contentLength)
    }

    InputStream newInputStream(Path path, OpenOption... options) {
        Channels.newInputStream(newByteChannel(path, [StandardOpenOption.READ] as Set<OpenOption>))
    }

    OutputStream newOutputStream(Path path, OpenOption... options) {
        dal(path).with { it.fs.operator.createOutputStream(it.key()) }
    }

    DirectoryStream<Path> newDirectoryStream(Path dir, DirectoryStream.Filter<? super Path> filter) {
        def d = dal(dir)
        List<Entry> entries
        try {
            entries = d.fs.operator.list(d.dirKey())
        } catch (OpenDALException e) {
            throw io(d, e)
        }
        List<Path> children = entries.findAll { it.path != d.dirKey() }
                .collect { Entry e -> (Path) new OpenDalPath(d.fs, '/' + e.path) }
                .findAll { filter == null || filter.accept(it) }
        new DirectoryStream<Path>() {
            Iterator<Path> iterator() { children.iterator() }
            void close() {}
        }
    }

    void createDirectory(Path dir, FileAttribute<?>... attrs) {
        def d = dal(dir)
        d.fs.operator.createDir(d.dirKey())
    }

    void delete(Path path) {
        def p = dal(path)
        def m = stat(p)
        p.fs.operator.delete(m == null || m.mode == Metadata.EntryMode.DIR ? p.dirKey() : p.key())
    }

    void copy(Path source, Path target, CopyOption... options) {
        def s = dal(source), t = dal(target)
        if (!s.fs.is(t.fs)) throw new UnsupportedOperationException('copying between buckets')
        s.fs.operator.copy(s.key(), t.key())
    }

    void move(Path source, Path target, CopyOption... options) {
        def s = dal(source), t = dal(target)
        if (!s.fs.is(t.fs)) throw new UnsupportedOperationException('moving between buckets')
        s.fs.operator.rename(s.key(), t.key())
    }

    boolean isSameFile(Path a, Path b) { a == b }

    boolean isHidden(Path path) { false }

    FileStore getFileStore(Path path) { throw new UnsupportedOperationException() }

    void checkAccess(Path path, AccessMode... modes) { stat(dal(path)) }

    def <V extends FileAttributeView> V getFileAttributeView(Path path, Class<V> type, LinkOption... options) { null }

    def <A extends BasicFileAttributes> A readAttributes(Path path, Class<A> type, LinkOption... options) {
        if (!type.isAssignableFrom(BasicFileAttributes)) throw new UnsupportedOperationException(type.name)
        def p = dal(path)
        def m = stat(p)
        boolean dir = m == null || m.mode == Metadata.EntryMode.DIR
        long size = dir ? 0L : m.contentLength
        FileTime modified = m?.lastModified != null ? FileTime.from(m.lastModified) : FileTime.fromMillis(0)
        (A) new BasicFileAttributes() {
            FileTime lastModifiedTime() { modified }
            FileTime lastAccessTime() { modified }
            FileTime creationTime() { modified }
            boolean isRegularFile() { !dir }
            boolean isDirectory() { dir }
            boolean isSymbolicLink() { false }
            boolean isOther() { false }
            long size() { size }
            Object fileKey() { null }
        }
    }

    Map<String, Object> readAttributes(Path path, String attributes, LinkOption... options) {
        def a = readAttributes(path, BasicFileAttributes)
        [size: (Object) a.size(), isDirectory: a.isDirectory(), isRegularFile: a.isRegularFile(), lastModifiedTime: a.lastModifiedTime()]
    }

    void setAttribute(Path path, String attribute, Object value, LinkOption... options) {
        throw new UnsupportedOperationException('setting attributes on an object')
    }

    // ---- the services: a URI's authority is the bucket (container...), except where noted

    @CompileStatic
    static class S3 extends OpenDalFileSystemProvider {
        String getScheme() { 's3' }
        String service() { 's3' }
        Map<String, String> fromAuthority(String a) { [bucket: a, root: '/'] }
    }

    @CompileStatic
    static class Gcs extends OpenDalFileSystemProvider {
        String getScheme() { 'gs' }
        String service() { 'gcs' }
        Map<String, String> fromAuthority(String a) { [bucket: a, root: '/'] }
    }

    @CompileStatic
    static class Azblob extends OpenDalFileSystemProvider {
        String getScheme() { 'azblob' }
        String service() { 'azblob' }
        Map<String, String> fromAuthority(String a) { [container: a, root: '/'] }
    }

    /** OpenDAL's in-memory service: one store per authority, for tests */
    @CompileStatic
    static class Memory extends OpenDalFileSystemProvider {
        String getScheme() { 'memory' }
        String service() { 'memory' }
        Map<String, String> fromAuthority(String a) { [root: '/'] }
    }

    /** the local file system through OpenDAL's fs service (opendalfs:///abs/path): the same code path as a store */
    @CompileStatic
    static class Fs extends OpenDalFileSystemProvider {
        String getScheme() { 'opendalfs' }
        String service() { 'fs' }
        Map<String, String> fromAuthority(String a) { [root: '/'] }
    }
}
