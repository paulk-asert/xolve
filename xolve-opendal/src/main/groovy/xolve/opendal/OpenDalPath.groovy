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

import java.nio.file.*

/** A path in an OpenDAL file system: "/dir/file.parquet", rooted at the bucket (or container...). */
@CompileStatic
class OpenDalPath implements Path {
    final OpenDalFileSystem fs
    /** normalized: no repeated or trailing slashes; absolute paths start with "/" */
    final String path

    OpenDalPath(OpenDalFileSystem fs, String path) {
        this.fs = fs
        String p = path.replaceAll('/+', '/')
        if (p.length() > 1 && p.endsWith('/')) p = p[0..-2]
        this.path = p
    }

    /** the key OpenDAL uses: relative to the operator's root, no leading slash */
    String key() { absolutePath().substring(1) }

    private String absolutePath() { path.startsWith('/') ? path : '/' + path }

    /** the key of this path as a directory ("dir/"), "" for the root */
    String dirKey() { String k = key(); k.isEmpty() ? '' : k + '/' }

    private List<String> names() { path.split('/').findAll { !it.isEmpty() } }

    FileSystem getFileSystem() { fs }

    boolean isAbsolute() { path.startsWith('/') }

    Path getRoot() { isAbsolute() ? new OpenDalPath(fs, '/') : null }

    Path getFileName() {
        def n = names()
        n.isEmpty() ? null : new OpenDalPath(fs, n.last())
    }

    Path getParent() {
        def n = names()
        if (n.isEmpty()) return null
        if (n.size() == 1) return isAbsolute() ? new OpenDalPath(fs, '/') : null
        new OpenDalPath(fs, (isAbsolute() ? '/' : '') + n[0..-2].join('/'))
    }

    int getNameCount() { names().size() }

    Path getName(int index) { new OpenDalPath(fs, names()[index]) }

    Path subpath(int begin, int end) { new OpenDalPath(fs, names().subList(begin, end).join('/')) }

    boolean startsWith(Path other) {
        if (!(other instanceof OpenDalPath) || other.fileSystem != fs || other.absolute != absolute) return false
        def a = names(), b = ((OpenDalPath) other).names()
        b.size() <= a.size() && a.subList(0, b.size()) == b
    }

    boolean endsWith(Path other) {
        if (!(other instanceof OpenDalPath) || other.fileSystem != fs) return false
        def a = names(), b = ((OpenDalPath) other).names()
        if (other.absolute) return this == other
        b.size() <= a.size() && a.subList(a.size() - b.size(), a.size()) == b
    }

    Path normalize() {
        List<String> out = []
        names().each { String n ->
            if (n == '.') return
            if (n == '..' && out && out.last() != '..') { out.removeLast(); return }
            out << n
        }
        new OpenDalPath(fs, (isAbsolute() ? '/' : '') + out.join('/'))
    }

    Path resolve(Path other) {
        if (other.absolute) return other
        String o = other.toString()
        if (o.isEmpty()) return this
        new OpenDalPath(fs, path == '/' ? '/' + o : path + '/' + o)
    }

    Path relativize(Path other) {
        def a = names(), b = ((OpenDalPath) other).names()
        int common = 0
        while (common < a.size() && common < b.size() && a[common] == b[common]) common++
        new OpenDalPath(fs, ((['..'] * (a.size() - common)) + b.subList(common, b.size())).join('/'))
    }

    URI toUri() {
        String encoded = new URI(null, null, absolutePath(), null).rawPath
        URI.create("${fs.provider.scheme}://${fs.authority}$encoded")
    }

    Path toAbsolutePath() { isAbsolute() ? this : new OpenDalPath(fs, '/' + path) }

    Path toRealPath(LinkOption... options) { toAbsolutePath().normalize() }

    WatchKey register(WatchService watcher, WatchEvent.Kind<?>[] events, WatchEvent.Modifier... modifiers) {
        throw new UnsupportedOperationException('watching an object store')
    }

    int compareTo(Path other) { path <=> ((OpenDalPath) other).path }

    boolean equals(Object o) { o instanceof OpenDalPath && ((OpenDalPath) o).fs.is(fs) && ((OpenDalPath) o).path == path }

    int hashCode() { path.hashCode() }

    String toString() { path }
}
