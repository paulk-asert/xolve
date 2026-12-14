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
package xolve.io

import groovy.transform.CompileStatic
import java.nio.file.FileSystemNotFoundException
import java.nio.file.FileSystems
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.spi.FileSystemProvider

/**
 * Data files as java.nio.file.Paths, local or not. A Path on a non-default file system (s3://,
 * gs://, memory://... from xolve-opendal's provider, or any other NIO provider) works wherever Xolve
 * takes a Path: Query.parquet, the scan, Xolve SQL tables, DataFusion, Beam workers.
 */
@CompileStatic
class XolvePaths {
    /** a path from a string: a URI with a scheme ("s3://bucket/dir/") or a local path */
    static Path of(String s) {
        int colon = s.indexOf('://')
        if (colon <= 1 || s.startsWith('file:')) return s.startsWith('file:') ? Path.of(URI.create(s)) : Path.of(s)
        URI uri = URI.create(s)
        try {
            return Path.of(uri)
        } catch (FileSystemNotFoundException ignored) {
            return FileSystems.newFileSystem(uri, [:] as Map<String, ?>).provider().getPath(uri)
        } catch (IllegalArgumentException | java.nio.file.ProviderNotFoundException e) {
            // not an installed provider (another class loader, as in some engines' workers): look again
            FileSystemProvider provider = null
            for (FileSystemProvider p : ServiceLoader.load(FileSystemProvider, Thread.currentThread().contextClassLoader)) {
                if (p.scheme.equalsIgnoreCase(uri.scheme)) { provider = p; break }
            }
            if (provider == null) throw e
            try {
                return provider.getPath(uri)
            } catch (FileSystemNotFoundException ignored) {
                provider.newFileSystem(uri, [:] as Map<String, ?>)
                return provider.getPath(uri)
            }
        }
    }

    /** the string a worker turns back into the same Path with {@link #of} */
    static String string(Path p) {
        isLocal(p) ? p.toAbsolutePath().toString() : p.toUri().toString()
    }

    static boolean isLocal(Path p) { p.fileSystem.is(FileSystems.default) }

    /**
     * Whether a file in a table's directory holds its data: it ends with the format's extension, and
     * its name doesn't start with '.' or '_', which Hadoop, Spark and Hive skip too (a macOS
     * AppleDouble file, ._part-0.parquet, on an exFAT or network volume; _SUCCESS; .crc files)
     */
    static boolean isDataFile(Path p, String extension) {
        String name = p.fileName?.toString() ?: ''
        name.endsWith(extension) && !name.startsWith('.') && !name.startsWith('_')
    }

    /** a table directory's data files, sorted (see {@link #isDataFile}) */
    static List<Path> dataFiles(Path dir, String extension) {
        java.nio.file.Files.list(dir).withCloseable { s -> s.filter { Path f -> isDataFile(f, extension) }.sorted().toList() }
    }
}
