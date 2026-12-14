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
package xolve.hop

import org.apache.hop.metadata.api.HopMetadataProperty

/** a table an XolveQuery transform's SQL can name: Parquet (or ORC) files at a path */
class XolveTableDef {
    @HopMetadataProperty(key = 'name')
    String name

    @HopMetadataProperty(key = 'path')
    String path

    XolveTableDef() {}

    XolveTableDef(String name, String path) { this.name = name; this.path = path }

    XolveTableDef(XolveTableDef t) { this(t.name, t.path) }
}
