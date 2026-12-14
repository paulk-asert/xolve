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
import org.apache.opendal.Operator

import java.nio.file.*
import java.nio.file.attribute.UserPrincipalLookupService
import java.nio.file.spi.FileSystemProvider
import java.util.concurrent.atomic.AtomicLong

/** One bucket (container, root...) of one OpenDAL service, as a java.nio.file.FileSystem. */
@CompileStatic
class OpenDalFileSystem extends FileSystem {
    final OpenDalFileSystemProvider provider
    final String authority
    final AsyncOperator async
    final Operator operator
    /** ranged reads and bytes read, for tests and demos */
    final AtomicLong reads = new AtomicLong(), bytesRead = new AtomicLong()
    private volatile boolean open = true
    /**
     * The last bytes of recently read files (their Parquet footers), by key and size: planning, key
     * ranges and the scan each open a file, and only the first open pays for its tail
     */
    private final Map<String, byte[]> tails = Collections.synchronizedMap(new LinkedHashMap<String, byte[]>(64, 0.75f, true) {
        protected boolean removeEldestEntry(Map.Entry<String, byte[]> eldest) { size() > 1024 }
    })

    /** the bytes [start, size) of a file, from the tail cache or one ranged read */
    byte[] tail(String key, long start, long size) {
        String k = "$key@$size#$start".toString()
        byte[] t = tails[k]
        if (t == null) {
            t = operator.read(key, start, size - start)
            reads.incrementAndGet()
            bytesRead.addAndGet(t.length)
            tails[k] = t
        }
        t
    }

    OpenDalFileSystem(OpenDalFileSystemProvider provider, String authority, AsyncOperator async) {
        this.provider = provider
        this.authority = authority
        this.async = async
        this.operator = async.blocking()
    }

    FileSystemProvider provider() { provider }

    void close() {
        if (!open) return
        open = false
        provider.forget(authority)
        operator.close()
        async.close()
    }

    boolean isOpen() { open }

    boolean isReadOnly() { false }

    String getSeparator() { '/' }

    Iterable<Path> getRootDirectories() { [(Path) new OpenDalPath(this, '/')] }

    Iterable<FileStore> getFileStores() { [] }

    Set<String> supportedFileAttributeViews() { ['basic'] as Set }

    Path getPath(String first, String... more) {
        new OpenDalPath(this, ([first] + (more as List<String>)).findAll { it }.join('/'))
    }

    PathMatcher getPathMatcher(String syntaxAndPattern) {
        def m = FileSystems.default.getPathMatcher(syntaxAndPattern)
        return { Path p -> m.matches(Path.of(p.toString())) } as PathMatcher
    }

    UserPrincipalLookupService getUserPrincipalLookupService() { throw new UnsupportedOperationException() }

    WatchService newWatchService() { throw new UnsupportedOperationException('watching an object store') }
}
